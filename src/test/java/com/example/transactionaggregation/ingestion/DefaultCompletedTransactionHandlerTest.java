package com.example.transactionaggregation.ingestion;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.time.OffsetDateTime;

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
        handler.handle(event("txn-1", LATE.toString(), "12.3400"), NOW, 0, 1L);

        verify(writer).appendActive("txn-1", LATE, "USD", BigInteger.valueOf(1234), NOW, 0, 1L);
    }

    @Test
    void allowsIdenticalRedelivery() {
        when(writer.appendActive("txn-duplicate", LATE, "USD", BigInteger.ONE, NOW, 0, 1L))
                .thenReturn(AppendResult.DUPLICATE);

        handler.handle(event("txn-duplicate", LATE.toString(), "0.01"), NOW, 0, 1L);
    }

    @Test
    void rejectsConflictingReuseOfAnEventId() {
        when(writer.appendActive("txn-conflict", LATE, "USD", BigInteger.ONE, NOW, 0, 1L))
                .thenReturn(AppendResult.CONFLICT);

        assertThrows(ConflictingTransactionException.class,
                () -> handler.handle(event("txn-conflict", LATE.toString(), "0.01"), NOW, 0, 1L));
    }

    @Test
    void letsRedisFailuresReachTheKafkaErrorHandler() {
        when(writer.appendActive("txn-failure", LATE, "USD", BigInteger.ONE, NOW, 0, 1L))
                .thenThrow(new RedisConnectionFailureException("Redis unavailable"));

        assertThrows(RedisConnectionFailureException.class,
                () -> handler.handle(event("txn-failure", LATE.toString(), "0.01"), NOW, 0, 1L));
    }

    @Test
    void rejectsMalformedTransactionBeforePersistence() {
        assertThrows(InvalidTransactionEventException.class,
                () -> handler.handle(event("txn-invalid", "2026-12-24T11:00:00Z", "0"), NOW, 0, 1L));

        verifyNoInteractions(writer);
    }

    @Test
    void rejectsExcessMinorUnitPrecisionBeforePersistence() {
        assertThrows(InvalidTransactionEventException.class,
                () -> handler.handle(event("txn-precision", "2026-12-24T11:00:00Z", "12.345"), NOW, 0, 1L));

        verifyNoInteractions(writer);
    }

    private static CompletedTransactionEvent event(String id, String timestamp, String amount) {
        return new CompletedTransactionEvent(
                id,
                OffsetDateTime.parse(timestamp),
                "USD",
                new BigDecimal(amount));
    }

}
