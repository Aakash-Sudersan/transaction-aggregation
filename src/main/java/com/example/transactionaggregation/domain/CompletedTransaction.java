package com.example.transactionaggregation.domain;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Currency;

public record CompletedTransaction(
        String eventId,
        Instant eventTimestamp,
        String currencyCode,
        BigDecimal amount) {

    public CompletedTransaction {
        if (eventId == null || eventId.isBlank()) {
            throw new InvalidTransactionEventException("Event ID is required");
        }
        if (eventTimestamp == null) {
            throw new InvalidTransactionEventException("Event timestamp is required");
        }
        if (currencyCode == null || !currencyCode.matches("[A-Z]{3}")) {
            throw new InvalidTransactionEventException("Currency must be an uppercase ISO 4217 code");
        }
        try {
            Currency.getInstance(currencyCode);
        } catch (IllegalArgumentException exception) {
            throw new InvalidTransactionEventException("Currency code is not recognized", exception);
        }
        if (amount == null || amount.signum() <= 0) {
            throw new InvalidTransactionEventException("Transaction amount must be positive");
        }
    }
}
