package com.example.transactionaggregation.application;

import com.example.transactionaggregation.domain.CompletedTransaction;
import com.example.transactionaggregation.domain.InvalidTransactionEventException;
import com.example.transactionaggregation.ingestion.CompletedTransactionEvent;
import org.springframework.stereotype.Component;

/** Converts the Kafka DTO into a validated domain transaction. */
@Component
public class CompletedTransactionMapper {

    public CompletedTransaction toDomain(CompletedTransactionEvent event) {
        if (event == null) {
            throw new InvalidTransactionEventException("Transaction event is required");
        }
        if (event.eventTimestamp() == null) {
            throw new InvalidTransactionEventException("Event timestamp is required");
        }

        return new CompletedTransaction(
                event.eventId(),
                event.eventTimestamp().toInstant(),
                event.currency(),
                event.amount());
    }
}
