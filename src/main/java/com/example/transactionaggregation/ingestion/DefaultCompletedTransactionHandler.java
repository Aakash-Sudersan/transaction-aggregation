package com.example.transactionaggregation.ingestion;

import com.example.transactionaggregation.application.CompletedTransactionMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import com.example.transactionaggregation.persistence.redis.RedisMinuteBucketWriter;
import org.springframework.stereotype.Service;

@Service
public class DefaultCompletedTransactionHandler implements CompletedTransactionHandler {
    private final CompletedTransactionMapper mapper;
    private final RedisMinuteBucketWriter writer;

    public DefaultCompletedTransactionHandler(CompletedTransactionMapper mapper, RedisMinuteBucketWriter writer) {
        this.mapper = mapper;
        this.writer = writer;
    }

    @Override
    public void handle(ConsumerRecord<?, byte[]> record) {
        var transaction = CompletedTransactionRecord.project(record, mapper);
        var result = writer.appendActive(transaction.eventId(), transaction.eventTimestamp(), transaction.currencyCode(),
                transaction.minorUnits(), transaction.admissionTime(), transaction.partition(), transaction.offset());
        if (result == RedisMinuteBucketWriter.AppendResult.CONFLICT) {
            throw new ConflictingTransactionException(transaction.eventId());
        }
    }
}
