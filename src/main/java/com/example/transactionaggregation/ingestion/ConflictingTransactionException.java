package com.example.transactionaggregation.ingestion;

public class ConflictingTransactionException extends RuntimeException {
    public ConflictingTransactionException(String eventId) {
        super("Event ID was reused with different transaction content: " + eventId);
    }
}
