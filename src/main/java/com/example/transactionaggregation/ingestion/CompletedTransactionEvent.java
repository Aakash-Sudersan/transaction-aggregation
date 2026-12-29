package com.example.transactionaggregation.ingestion;

import java.math.BigDecimal;
import java.time.OffsetDateTime;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Kafka DTO for the completed-transaction event contract.
 *
 * <p>The amount is represented as a decimal string in the Kafka JSON payload
 * and mapped to {@link BigDecimal} to preserve its exact value.</p>
 */
public record CompletedTransactionEvent(
        @JsonProperty("event_id") String eventId,
        @JsonProperty("event_timestamp") OffsetDateTime eventTimestamp,
        @JsonProperty("currency") String currency,
        @JsonProperty("amount") BigDecimal amount) {
}
