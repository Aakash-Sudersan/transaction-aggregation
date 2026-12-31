package com.example.transactionaggregation.ingestion;

import java.time.Instant;

/** Application boundary implemented by the transaction-processing slice. */
public interface CompletedTransactionHandler {

    void handle(CompletedTransactionEvent event, Instant admissionTime, int partition, long offset);
}
