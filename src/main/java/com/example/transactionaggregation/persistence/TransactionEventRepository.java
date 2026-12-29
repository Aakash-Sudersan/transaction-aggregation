package com.example.transactionaggregation.persistence;

import java.math.BigInteger;
import java.time.Instant;
import java.util.Map;

import com.example.transactionaggregation.domain.CompletedTransaction;

public interface TransactionEventRepository {
    InsertResult insertIfAbsent(CompletedTransaction transaction, Instant ingestedAt);

    AggregateTotals aggregateSince(Instant windowStart, Instant windowEnd);

    record AggregateTotals(Map<String, BigInteger> totals, Instant lastUpdatedAt) {}

    enum InsertResult { INSERTED, DUPLICATE, CONFLICT }
}
