package com.example.transactionaggregation.ingestion;

import java.time.Clock;
import java.time.Instant;

import com.example.transactionaggregation.application.CompletedTransactionMapper;
import com.example.transactionaggregation.domain.CompletedTransaction;
import com.example.transactionaggregation.persistence.redis.RedisMinuteBucketWriter;
import org.springframework.stereotype.Service;

@Service
public class DefaultCompletedTransactionHandler implements CompletedTransactionHandler {
    private final CompletedTransactionMapper mapper;
    private final RedisMinuteBucketWriter writer;
    private final Clock clock;

    public DefaultCompletedTransactionHandler(CompletedTransactionMapper mapper, RedisMinuteBucketWriter writer, Clock clock) {
        this.mapper = mapper;
        this.writer = writer;
        this.clock = clock;
    }

    @Override
    public void handle(CompletedTransactionEvent event) {
        Instant now = clock.instant();
        CompletedTransaction transaction = mapper.toDomain(event);
        var result = writer.append(transaction.eventId(), transaction.eventTimestamp(), transaction.currencyCode(),
                transaction.amountMinorUnits(), now);
        if (result == RedisMinuteBucketWriter.AppendResult.CONFLICT) {
            throw new ConflictingTransactionException(transaction.eventId());
        }
    }
}
