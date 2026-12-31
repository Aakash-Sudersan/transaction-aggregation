package com.example.transactionaggregation.ingestion;

import com.fasterxml.jackson.annotation.JsonProperty;
import tools.jackson.databind.JsonNode;

/**
 * Kafka DTO for the completed-transaction event contract.
 *
 * <p>The amount is represented as a decimal string in the Kafka JSON payload
 * and retained as a JSON node until its plain-decimal representation is validated.</p>
 */
public record CompletedTransactionEvent(
        @JsonProperty("event_id") JsonNode eventId,
        @JsonProperty("event_timestamp") JsonNode eventTimestamp,
        @JsonProperty("currency") JsonNode currency,
        @JsonProperty("amount") JsonNode amount) {
}
