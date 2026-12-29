package com.example.transactionaggregation.ingestion;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Map;

import com.example.transactionaggregation.application.CompletedTransactionMapper;
import com.example.transactionaggregation.domain.CompletedTransaction;
import com.example.transactionaggregation.domain.InvalidTransactionEventException;
import com.example.transactionaggregation.persistence.TransactionEventRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class DefaultCompletedTransactionHandlerTest {
    private static final Instant NOW = Instant.parse("2026-12-24T12:00:00Z");

    private final RecordingRepository repository = new RecordingRepository();
    private DefaultCompletedTransactionHandler handler;

    @BeforeEach
    void setUp() {
        handler = new DefaultCompletedTransactionHandler(
                new CompletedTransactionMapper(), repository, Clock.fixed(NOW, ZoneOffset.UTC));
    }

    @Test
    void storesAnEligibleLateArrivingTransaction() {
        handler.handle(event("txn-1", "2026-12-24T11:00:00Z", "12.34"));

        assertEquals(1, repository.insertCount);
        assertEquals("txn-1", repository.lastTransaction.eventId());
        assertEquals(NOW, repository.lastIngestedAt);
    }

    @Test
    void includesEventAtInclusiveWindowStart() {
        handler.handle(event("txn-start", "2026-12-23T12:00:00Z", "1"));

        assertEquals(1, repository.insertCount);
    }

    @Test
    void ignoresEventAtExclusiveRequestTimeAndFutureEvents() {
        handler.handle(event("txn-now", "2026-12-24T12:00:00Z", "1"));
        handler.handle(event("txn-future", "2026-12-24T12:00:01Z", "1"));

        assertEquals(0, repository.insertCount);
    }

    @Test
    void ignoresTransactionsOlderThanTheRollingWindow() {
        handler.handle(event("txn-expired", "2026-12-23T11:59:59Z", "1"));

        assertEquals(0, repository.insertCount);
    }

    @Test
    void allowsIdenticalRedelivery() {
        repository.nextResult = TransactionEventRepository.InsertResult.DUPLICATE;

        handler.handle(event("txn-duplicate", "2026-12-24T11:00:00Z", "12.34"));

        assertEquals(1, repository.insertCount);
    }

    @Test
    void rejectsConflictingReuseOfAnEventId() {
        repository.nextResult = TransactionEventRepository.InsertResult.CONFLICT;

        assertThrows(ConflictingTransactionException.class,
                () -> handler.handle(event("txn-conflict", "2026-12-24T11:00:00Z", "12.34")));
    }

    @Test
    void rejectsMalformedTransactionBeforePersistence() {
        assertThrows(InvalidTransactionEventException.class,
                () -> handler.handle(event("txn-invalid", "2026-12-24T11:00:00Z", "0")));

        assertEquals(0, repository.insertCount);
    }

    @Test
    void rejectsAmountsWithUnsupportedMinorUnitPrecisionWithoutRounding() {
        assertThrows(InvalidTransactionEventException.class,
                () -> handler.handle(event("txn-precision", "2026-12-24T11:00:00Z", "12.345")));
        assertEquals(0, repository.insertCount);
    }

    @Test
    void acceptsRedundantTrailingZeroesAtTheCurrencyPrecision() {
        handler.handle(event("txn-trailing-zeroes", "2026-12-24T11:00:00Z", "12.3400"));

        assertEquals(1, repository.insertCount);
        assertEquals("1234", repository.lastTransaction.amountMinorUnits().toString());
    }

    private static CompletedTransactionEvent event(String id, String timestamp, String amount) {
        return new CompletedTransactionEvent(
                id,
                OffsetDateTime.parse(timestamp),
                "USD",
                new BigDecimal(amount));
    }

    private static final class RecordingRepository implements TransactionEventRepository {
        private int insertCount;
        private CompletedTransaction lastTransaction;
        private Instant lastIngestedAt;
        private InsertResult nextResult = InsertResult.INSERTED;

        @Override
        public InsertResult insertIfAbsent(CompletedTransaction transaction, Instant ingestedAt) {
            insertCount++;
            lastTransaction = transaction;
            lastIngestedAt = ingestedAt;
            return nextResult;
        }

        @Override
        public AggregateTotals aggregateSince(Instant windowStart, Instant windowEnd) {
            return new AggregateTotals(Map.of(), null);
        }
    }
}
