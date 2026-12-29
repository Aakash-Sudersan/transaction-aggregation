package com.example.transactionaggregation.ingestion;

/** Application boundary implemented by the transaction-processing slice. */
public interface CompletedTransactionHandler {

    void handle(CompletedTransactionEvent event);
}
