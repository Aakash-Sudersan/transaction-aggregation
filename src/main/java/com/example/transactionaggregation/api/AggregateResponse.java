package com.example.transactionaggregation.api;

import java.time.Instant;
import java.util.Map;

import com.fasterxml.jackson.annotation.JsonProperty;

/** Response DTO for the current rolling 24-hour currency aggregate. */
public record AggregateResponse(
        @JsonProperty("window_start_utc") Instant windowStartUtc,
        @JsonProperty("window_end_utc") Instant windowEndUtc,
        @JsonProperty("last_updated_utc") Instant lastUpdatedUtc,
        @JsonProperty("calculated_at_utc") Instant calculatedAtUtc,
        @JsonProperty("totals") Map<String, String> totals) {
}
