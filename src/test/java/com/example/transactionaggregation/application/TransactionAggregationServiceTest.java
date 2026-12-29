package com.example.transactionaggregation.application;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;

import com.example.transactionaggregation.persistence.TransactionEventRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class TransactionAggregationServiceTest {
    private static final Instant REQUEST_TIME = Instant.parse("2026-12-24T12:00:00Z");

    @Mock
    private TransactionEventRepository repository;

    private TransactionAggregationService service;

    @BeforeEach
    void setUp() {
        service = new TransactionAggregationService(repository, Clock.fixed(REQUEST_TIME, ZoneOffset.UTC));
    }

    @Test
    void returnsCurrencyTotalsAndTheExactRollingWindow() {
        Instant lastUpdatedAt = Instant.parse("2026-12-24T11:58:00Z");
        when(repository.aggregateSince(Instant.parse("2026-12-23T12:00:00Z"), REQUEST_TIME))
                .thenReturn(new TransactionEventRepository.AggregateTotals(
                        Map.of("USD", new BigDecimal("123.4500"), "EUR", new BigDecimal("75.1")),
                        lastUpdatedAt));

        var response = service.currentAggregate();

        assertEquals(Instant.parse("2026-12-23T12:00:00Z"), response.windowStartUtc());
        assertEquals(REQUEST_TIME, response.windowEndUtc());
        assertEquals(REQUEST_TIME, response.calculatedAtUtc());
        assertEquals(lastUpdatedAt, response.lastUpdatedUtc());
        assertEquals(Map.of("USD", "123.45", "EUR", "75.1"), response.totals());
    }

    @Test
    void returnsEmptyTotalsAndNullLastUpdatedWhenNoEventsQualify() {
        when(repository.aggregateSince(Instant.parse("2026-12-23T12:00:00Z"), REQUEST_TIME))
                .thenReturn(new TransactionEventRepository.AggregateTotals(Map.of(), null));

        var response = service.currentAggregate();

        assertEquals(Map.of(), response.totals());
        assertNull(response.lastUpdatedUtc());
    }
}
