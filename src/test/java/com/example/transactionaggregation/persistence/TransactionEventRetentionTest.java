package com.example.transactionaggregation.persistence;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;

import com.example.transactionaggregation.domain.CompletedTransaction;
import org.junit.jupiter.api.Test;

class TransactionEventRetentionTest {
    private static final Instant NOW = Instant.parse("2026-12-24T12:00:00Z");

    @Test
    void removesRowsOlderThan48Hours() {
        RecordingRepository repository = new RecordingRepository();
        TransactionEventRetention retention = new TransactionEventRetention(
                repository, Clock.fixed(NOW, ZoneOffset.UTC));

        retention.removeExpiredEvents();

        assertEquals(Instant.parse("2026-12-22T12:00:00Z"), repository.cutoff);
    }

    private static final class RecordingRepository implements TransactionEventRepository {
        private Instant cutoff;

        @Override
        public InsertResult insertIfAbsent(CompletedTransaction transaction, Instant ingestedAt) {
            throw new UnsupportedOperationException();
        }

        @Override
        public AggregateTotals aggregateSince(Instant windowStart, Instant windowEnd) {
            return new AggregateTotals(Map.of(), null);
        }

        @Override
        public int deleteBefore(Instant cutoff) {
            this.cutoff = cutoff;
            return 0;
        }
    }
}
