package com.example.transactionaggregation.ingestion;

import org.apache.kafka.clients.consumer.ConsumerRecord;

/** Application boundary implemented by the transaction-processing slice. */
public interface CompletedTransactionHandler {

    void handle(ConsumerRecord<?, byte[]> record);
}
