package com.example.transactionaggregation.application;

import com.example.transactionaggregation.api.AggregateResponse;
import com.example.transactionaggregation.persistence.redis.RedisAggregateReader;
import org.springframework.stereotype.Service;

@Service
public class TransactionAggregationService {
    private final RedisAggregateReader reader;

    public TransactionAggregationService(RedisAggregateReader reader) {
        this.reader = reader;
    }

    public AggregateResponse currentAggregate() {
        var aggregate = reader.currentActiveAggregate();
        return new AggregateResponse(aggregate.windowStart(), aggregate.windowEnd(), aggregate.lastUpdatedAt(),
                aggregate.windowEnd(), aggregate.totals());
    }
}
