package com.example.transactionaggregation.ingestion;

import java.time.Instant;

import com.example.transactionaggregation.application.CompletedTransactionMapper;
import com.example.transactionaggregation.domain.CompletedTransaction;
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
    public void handle(CompletedTransactionEvent event, Instant admissionTime, int partition, long offset) {
        CompletedTransaction transaction = mapper.toDomain(event);
        var result = writer.appendActive(transaction.eventId(), transaction.eventTimestamp(), transaction.currencyCode(),
                transaction.amountMinorUnits(), admissionTime, partition, offset);
        if (result == RedisMinuteBucketWriter.AppendResult.CONFLICT) {
            throw new ConflictingTransactionException(transaction.eventId());
        }
    }
}
