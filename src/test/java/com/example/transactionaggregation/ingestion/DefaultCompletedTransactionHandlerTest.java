package com.example.transactionaggregation.ingestion;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.math.BigInteger;
import java.time.Instant;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.header.internals.RecordHeaders;

import com.example.transactionaggregation.application.CompletedTransactionMapper;
import com.example.transactionaggregation.domain.InvalidTransactionEventException;
import com.example.transactionaggregation.persistence.redis.RedisMinuteBucketWriter;
import com.example.transactionaggregation.persistence.redis.RedisMinuteBucketWriter.AppendResult;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.RedisConnectionFailureException;

@ExtendWith(MockitoExtension.class)
class DefaultCompletedTransactionHandlerTest {
    private static final Instant NOW = Instant.parse("2026-12-24T12:00:00Z");

    private static final Instant LATE = Instant.parse("2026-12-24T11:00:00Z");

    @Mock
    private RedisMinuteBucketWriter writer;
    private DefaultCompletedTransactionHandler handler;

    @BeforeEach
    void setUp() {
        handler = new DefaultCompletedTransactionHandler(
                new CompletedTransactionMapper(), writer);
    }

    @Test
    void passesValidatedEventTimeAndCanonicalMinorUnitsToRedis() {
        handler.handle(event("txn-1", LATE.toString(), "12.3400"));

        verify(writer).appendActive("txn-1", LATE, "USD", BigInteger.valueOf(1234), NOW, 0, 1L);
    }

    @Test
    void allowsIdenticalRedelivery() {
        when(writer.appendActive("txn-duplicate", LATE, "USD", BigInteger.ONE, NOW, 0, 1L))
                .thenReturn(AppendResult.DUPLICATE);

        handler.handle(event("txn-duplicate", LATE.toString(), "0.01"));
    }

    @Test
    void rejectsConflictingReuseOfAnEventId() {
        when(writer.appendActive("txn-conflict", LATE, "USD", BigInteger.ONE, NOW, 0, 1L))
                .thenReturn(AppendResult.CONFLICT);

        assertThrows(ConflictingTransactionException.class,
                () -> handler.handle(event("txn-conflict", LATE.toString(), "0.01")));
    }

    @Test
    void letsRedisFailuresReachTheKafkaErrorHandler() {
        when(writer.appendActive("txn-failure", LATE, "USD", BigInteger.ONE, NOW, 0, 1L))
                .thenThrow(new RedisConnectionFailureException("Redis unavailable"));

        assertThrows(RedisConnectionFailureException.class,
                () -> handler.handle(event("txn-failure", LATE.toString(), "0.01")));
    }

    @Test
    void rejectsMalformedTransactionBeforePersistence() {
        assertThrows(InvalidTransactionEventException.class,
                () -> handler.handle(event("txn-invalid", "2026-12-24T11:00:00Z", "0")));

        verifyNoInteractions(writer);
    }

    @Test
    void rejectsExcessMinorUnitPrecisionBeforePersistence() {
        assertThrows(InvalidTransactionEventException.class,
                () -> handler.handle(event("txn-precision", "2026-12-24T11:00:00Z", "12.345")));

        verifyNoInteractions(writer);
    }

    @Test
    void domainAndAmountErrorsTakePrecedenceOverMissingAdmissionTimestamp() {
        for (String payload : java.util.List.of(
                "{\"event_id\":\"bad\",\"currency\":\"USD\",\"amount\":\"1\"}",
                "{\"event_id\":\"bad\",\"event_timestamp\":\"2026-12-24T11:00:00Z\",\"currency\":\"USD\",\"amount\":\"1E+2147483647\"}",
                "{\"event_id\":\"bad\",\"event_timestamp\":\"2026-12-24T11:00:00Z\",\"currency\":\"USD\",\"amount\":1}",
                "{\"event_id\":\"bad\",\"event_timestamp\":\"2026-12-24T11:00:00Z\",\"currency\":\"USD\",\"amount\":\"1E-3\"}",
                "{\"event_id\":123,\"event_timestamp\":\"2026-12-24T11:00:00Z\",\"currency\":\"USD\",\"amount\":\"1\"}",
                "{\"event_id\":\"bad\",\"event_timestamp\":1234,\"currency\":\"USD\",\"amount\":\"1\"}",
                "{\"event_id\":\"bad\",\"event_timestamp\":\"2026-12-24T11:00:00\",\"currency\":\"USD\",\"amount\":\"1\"}")) {
            var invalid = record(payload.getBytes(StandardCharsets.UTF_8), -1);
            assertThrows(InvalidTransactionEventException.class, () -> handler.handle(invalid));
            assertThrows(InvalidTransactionEventException.class,
                    () -> CompletedTransactionRecord.project(invalid, new CompletedTransactionMapper()));
        }
        verifyNoInteractions(writer);
    }

    @Test
    void validPayloadWithoutAdmissionTimestampRemainsRetryable() {
        var valid = record(event("valid", LATE.toString(), "1").value(), -1);
        assertThrows(com.example.transactionaggregation.persistence.redis.RedisWriteFailedException.class,
                () -> handler.handle(valid));
        verifyNoInteractions(writer);
    }

    private static ConsumerRecord<String, byte[]> event(String id, String timestamp, String amount) {
        byte[] payload = """
                {"event_id":"%s","event_timestamp":"%s","currency":"USD","amount":"%s"}
                """.formatted(id, timestamp, amount).getBytes(StandardCharsets.UTF_8);
        return record(payload, NOW.toEpochMilli());
    }

    private static ConsumerRecord<String, byte[]> record(byte[] payload, long timestamp) {
        return new ConsumerRecord<>("completed", 0, 1L, timestamp, TimestampType.CREATE_TIME, 0, payload.length,
                "key", payload, new RecordHeaders(), Optional.empty());
    }
}
