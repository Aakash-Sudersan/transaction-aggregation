package com.example.transactionaggregation.application;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.regex.Pattern;

import com.example.transactionaggregation.domain.CompletedTransaction;
import com.example.transactionaggregation.domain.InvalidTransactionEventException;
import com.example.transactionaggregation.ingestion.CompletedTransactionEvent;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;

/** Converts the Kafka DTO into a validated domain transaction. */
@Component
public class CompletedTransactionMapper {
    private static final Pattern PLAIN_DECIMAL = Pattern.compile("[0-9]+(?:\\.[0-9]+)?");

    public CompletedTransaction toDomain(CompletedTransactionEvent event) {
        if (event == null) {
            throw new InvalidTransactionEventException("Transaction event is required");
        }
        if (event.eventTimestamp() == null || event.eventTimestamp().isNull()) {
            throw new InvalidTransactionEventException("Event timestamp is required");
        }

        if (event.amount() == null || event.amount().isNull()) {
            throw new InvalidTransactionEventException("Transaction amount must be positive");
        }
        if (!event.amount().isString() || !PLAIN_DECIMAL.matcher(event.amount().stringValue()).matches()) {
            throw new InvalidTransactionEventException("Transaction amount must be a plain decimal string");
        }
        var timestamp = parseTimestamp(event.eventTimestamp());
        return new CompletedTransaction(
                stringField(event.eventId(), "Event ID is required"),
                timestamp.toInstant(),
                stringField(event.currency(), "Currency must be an uppercase ISO 4217 code"),
                new BigDecimal(event.amount().stringValue()));
    }

    private static String stringField(JsonNode field, String failure) {
        if (field == null || !field.isString()) {
            throw new InvalidTransactionEventException(failure);
        }
        return field.stringValue();
    }

    private static OffsetDateTime parseTimestamp(JsonNode field) {
        String value = stringField(field, "Event timestamp must be a string with an explicit timezone");
        try {
            return OffsetDateTime.parse(value);
        } catch (DateTimeParseException exception) {
            throw new InvalidTransactionEventException("Event timestamp must be ISO 8601 with an explicit timezone", exception);
        }
    }
}
