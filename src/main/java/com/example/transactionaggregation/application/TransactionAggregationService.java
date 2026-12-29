package com.example.transactionaggregation.application;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

import com.example.transactionaggregation.api.AggregateResponse;
import com.example.transactionaggregation.persistence.TransactionEventRepository;
import org.springframework.stereotype.Service;

@Service
public class TransactionAggregationService {
    private static final Duration WINDOW = Duration.ofHours(24);

    private final TransactionEventRepository repository;
    private final Clock clock;

    public TransactionAggregationService(TransactionEventRepository repository, Clock clock) {
        this.repository = repository;
        this.clock = clock;
    }

    public AggregateResponse currentAggregate() {
        Instant calculatedAt = clock.instant();
        Instant windowStart = calculatedAt.minus(WINDOW);
        var aggregate = repository.aggregateSince(windowStart, calculatedAt);
        Map<String, String> totals = new LinkedHashMap<>();
        aggregate.totals().forEach((currency, amount) -> totals.put(currency, amount.stripTrailingZeros().toPlainString()));
        return new AggregateResponse(windowStart, calculatedAt, aggregate.lastUpdatedAt(), calculatedAt, totals);
    }
}
