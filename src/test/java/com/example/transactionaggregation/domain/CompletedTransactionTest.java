package com.example.transactionaggregation.domain;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

class CompletedTransactionTest {
    private static final Instant TIMESTAMP = Instant.parse("2026-12-24T11:00:00Z");

    @ParameterizedTest
    @CsvSource({
        "JPY, 120, 120.00, 120",
        "USD, 12.34, 12.3400, 1234",
        "KWD, 1.234, 1.2340, 1234",
        "USD, 9223372036854775808.01, 9223372036854775808.0100, 922337203685477580801"
    })
    void convertsEquivalentDecimalAmountsToTheSameExactMinorUnits(
            String currency, String amount, String amountWithTrailingZeroes, String expectedMinorUnits) {
        BigInteger expected = new BigInteger(expectedMinorUnits);
        assertEquals(expected, transaction(currency, amount).amountMinorUnits());
        assertEquals(expected, transaction(currency, amountWithTrailingZeroes).amountMinorUnits());
    }

    @ParameterizedTest
    @CsvSource({"JPY, 120.01", "USD, 12.3450", "KWD, 1.2345", "XXX, 1"})
    void rejectsAmountsThatCannotBeRepresentedInTheCurrencyMinorUnits(String currency, String amount) {
        assertThrows(InvalidTransactionEventException.class, () -> transaction(currency, amount));
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {"0.000", "-1.00"})
    void rejectsMissingAndNonPositiveAmounts(String amount) {
        BigDecimal decimal = amount == null ? null : new BigDecimal(amount);
        assertThrows(InvalidTransactionEventException.class,
                () -> new CompletedTransaction("txn-1", TIMESTAMP, "USD", decimal));
    }

    private static CompletedTransaction transaction(String currency, String amount) {
        return new CompletedTransaction("txn-1", TIMESTAMP, currency, new BigDecimal(amount));
    }
}
