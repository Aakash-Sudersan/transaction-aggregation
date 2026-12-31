package com.example.transactionaggregation.application;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.Map;

import com.example.transactionaggregation.persistence.redis.RedisAggregateReader;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class TransactionAggregationServiceTest {
    private static final Instant WINDOW_START = Instant.parse("2026-12-23T12:00:00Z");
    private static final Instant REQUEST_TIME = Instant.parse("2026-12-24T12:00:00Z");

    @Mock
    private RedisAggregateReader reader;

    private TransactionAggregationService service;

    @BeforeEach
    void setUp() {
        service = new TransactionAggregationService(reader);
    }

    @Test
    void returnsCurrencyTotalsAndTheExactRollingWindow() {
        Instant lastUpdatedAt = Instant.parse("2026-12-24T11:58:00Z");
        when(reader.currentActiveAggregate())
                .thenReturn(new RedisAggregateReader.Result(WINDOW_START, REQUEST_TIME, lastUpdatedAt,
                        Map.of("USD", "123.45", "EUR", "75.1")));

        var response = service.currentAggregate();

        assertEquals(WINDOW_START, response.windowStartUtc());
        assertEquals(REQUEST_TIME, response.windowEndUtc());
        assertEquals(REQUEST_TIME, response.calculatedAtUtc());
        assertEquals(lastUpdatedAt, response.lastUpdatedUtc());
        assertEquals(Map.of("USD", "123.45", "EUR", "75.1"), response.totals());
    }

    @Test
    void returnsEmptyTotalsAndNullLastUpdatedWhenNoEventsQualify() {
        when(reader.currentActiveAggregate())
                .thenReturn(new RedisAggregateReader.Result(WINDOW_START, REQUEST_TIME, null, Map.of()));

        var response = service.currentAggregate();

        assertEquals(Map.of(), response.totals());
        assertNull(response.lastUpdatedUtc());
    }
}
