package com.example.transactionaggregation.ingestion;

import java.time.Instant;
import java.math.BigInteger;

import com.example.transactionaggregation.application.CompletedTransactionMapper;
import com.example.transactionaggregation.persistence.redis.RedisMinuteBucketWriter.CandidateRecord;

import com.example.transactionaggregation.domain.InvalidTransactionEventException;
import com.example.transactionaggregation.persistence.redis.RedisWriteFailedException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.errors.SerializationException;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;

/** Shared decoding and stable admission time for live ingestion and recovery. */
final class CompletedTransactionRecord {
    private static final ThreadLocal<JacksonJsonDeserializer<CompletedTransactionEvent>> DESERIALIZER =
            ThreadLocal.withInitial(() -> new JacksonJsonDeserializer<>(CompletedTransactionEvent.class, false));

    private CompletedTransactionRecord() {}

    static CandidateRecord project(ConsumerRecord<?, byte[]> record, CompletedTransactionMapper mapper) {
        var transaction = mapper.toDomain(decode(record));
        BigInteger minorUnits = transaction.amountMinorUnits();
        return new CandidateRecord(transaction.eventId(), transaction.eventTimestamp(), transaction.currencyCode(),
                minorUnits, admissionTime(record), record.partition(), record.offset());
    }

    private static CompletedTransactionEvent decode(ConsumerRecord<?, byte[]> record) {
        if (record.value() == null) {
            throw new InvalidTransactionEventException("Transaction event payload is required (null Kafka value)");
        }
        try {
            return DESERIALIZER.get().deserialize(record.topic(), record.value());
        } catch (SerializationException exception) {
            Throwable cause = exception.getCause();
            throw new InvalidTransactionEventException("Cannot decode transaction event JSON: "
                    + (cause == null ? exception.getMessage() : cause.getMessage()), exception);
        }
    }

    static Instant admissionTime(ConsumerRecord<?, byte[]> record) {
        if (record.timestamp() < 0) {
            throw new RedisWriteFailedException("Completed transaction has no Kafka admission timestamp");
        }
        return Instant.ofEpochMilli(record.timestamp());
    }
}
