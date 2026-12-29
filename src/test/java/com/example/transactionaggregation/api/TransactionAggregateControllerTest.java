package com.example.transactionaggregation.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.Map;

import com.example.transactionaggregation.application.TransactionAggregationService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class TransactionAggregateControllerTest {
    @Mock
    private TransactionAggregationService service;

    @InjectMocks
    private TransactionAggregateController controller;

    @Test
    void returnsTheCurrentAggregateFromTheService() {
        AggregateResponse expected = new AggregateResponse(
                Instant.parse("2026-12-23T12:00:00Z"),
                Instant.parse("2026-12-24T12:00:00Z"),
                Instant.parse("2026-12-24T11:59:00Z"),
                Instant.parse("2026-12-24T12:00:00Z"),
                Map.of("USD", "12.34"));
        when(service.currentAggregate()).thenReturn(expected);

        assertEquals(expected, controller.aggregate());
    }
}
