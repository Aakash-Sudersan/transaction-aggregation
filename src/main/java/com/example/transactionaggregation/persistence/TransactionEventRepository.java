package com.example.transactionaggregation.persistence;

import java.time.Instant;
import java.math.BigDecimal;
import java.util.Map;

import com.example.transactionaggregation.domain.CompletedTransaction;

public interface TransactionEventRepository {

    InsertResult insertIfAbsent(CompletedTransaction transaction, Instant ingestedAt);

    AggregateTotals aggregateSince(Instant windowStart, Instant windowEnd);

    int deleteBefore(Instant cutoff);

    record AggregateTotals(Map<String, BigDecimal> totals, Instant lastUpdatedAt) {}

    enum InsertResult {
        INSERTED,
        DUPLICATE,
        CONFLICT
    }
}
