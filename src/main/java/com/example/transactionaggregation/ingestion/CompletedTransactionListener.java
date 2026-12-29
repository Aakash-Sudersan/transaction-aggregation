package com.example.transactionaggregation.ingestion;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "app.kafka.listener.enabled", havingValue = "true")
public class CompletedTransactionListener {

    private final CompletedTransactionHandler handler;

    public CompletedTransactionListener(CompletedTransactionHandler handler) {
        this.handler = handler;
    }

    @KafkaListener(topics = "${app.kafka.completed-topic}")
    public void onMessage(CompletedTransactionEvent event) {
        handler.handle(event);
    }
}
