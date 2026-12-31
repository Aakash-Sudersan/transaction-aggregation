package com.example.transactionaggregation.domain;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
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
        Currency currency;
        try {
            currency = Currency.getInstance(currencyCode);
        } catch (IllegalArgumentException exception) {
            throw new InvalidTransactionEventException("Currency code is not recognized", exception);
        }
        if (amount == null || amount.signum() <= 0) {
            throw new InvalidTransactionEventException("Transaction amount must be positive");
        }
        if (amount.scale() < 0) {
            throw new InvalidTransactionEventException("Transaction amount must be a plain decimal string");
        }
        int fractionDigits = currency.getDefaultFractionDigits();
        if (fractionDigits < 0) {
            throw new InvalidTransactionEventException("Currency has no defined minor-unit precision");
        }
        if (amount.scale() > fractionDigits && amount.stripTrailingZeros().scale() > fractionDigits) {
            throw new InvalidTransactionEventException("Transaction amount exceeds the currency minor-unit precision");
        }
    }

    /** Returns the exact amount in the transaction currency's minor units. */
    public BigInteger amountMinorUnits() {
        int fractionDigits = Currency.getInstance(currencyCode).getDefaultFractionDigits();
        try {
            return amount.setScale(fractionDigits, RoundingMode.UNNECESSARY).unscaledValue();
        } catch (ArithmeticException exception) {
            throw new InvalidTransactionEventException("Transaction amount cannot be converted to exact minor units", exception);
        }
    }
}
