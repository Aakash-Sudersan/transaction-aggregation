package com.example.transactionaggregation.ingestion;

import com.example.transactionaggregation.application.CompletedTransactionMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import com.example.transactionaggregation.persistence.redis.RedisMinuteBucketWriter;
import com.example.transactionaggregation.persistence.redis.RedisRebuildCoordination;
import com.example.transactionaggregation.persistence.redis.RedisWriteFailedException;
import com.example.transactionaggregation.persistence.redis.RedisMinuteBucketWriter.CandidateRecord;
import org.springframework.stereotype.Service;

@Service
public class DefaultCompletedTransactionHandler implements CompletedTransactionHandler {
    private final CompletedTransactionMapper mapper;
    private final RedisMinuteBucketWriter writer;
    private final KafkaAdmissionPolicy admissionPolicy;
    private final RedisRebuildCoordination coordination;

    public DefaultCompletedTransactionHandler(CompletedTransactionMapper mapper, RedisMinuteBucketWriter writer,
                                              KafkaAdmissionPolicy admissionPolicy, RedisRebuildCoordination coordination) {
        this.mapper = mapper;
        this.writer = writer;
        this.admissionPolicy = admissionPolicy;
        this.coordination = coordination;
    }

    @Override
    public void handle(ConsumerRecord<?, byte[]> record) {
        CandidateRecord transaction;
        try {
            transaction = CompletedTransactionRecord.project(record, mapper, admissionPolicy);
        } catch (RedisWriteFailedException incompatible) {
            try {
                coordination.invalidateReady();
            } catch (RuntimeException invalidationFailure) {
                incompatible.addSuppressed(invalidationFailure);
            }
            throw incompatible;
        }
        var result = writer.appendActive(transaction.eventId(), transaction.eventTimestamp(), transaction.currencyCode(),
                transaction.minorUnits(), transaction.admissionTime(), transaction.partition(), transaction.offset(), admissionPolicy.timestampType());
        if (result == RedisMinuteBucketWriter.AppendResult.CONFLICT) {
            throw new ConflictingTransactionException(transaction.eventId());
        }
    }
}
