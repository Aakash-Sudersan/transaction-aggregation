package com.example.transactionaggregation.ingestion;

import com.example.transactionaggregation.domain.InvalidTransactionEventException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.errors.SerializationException;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "app.kafka.listener.enabled", havingValue = "true")
public class CompletedTransactionListener {

    private final CompletedTransactionHandler handler;
    // Keep the same JSON decoding semantics and ignore producer type headers.
    private final JacksonJsonDeserializer<CompletedTransactionEvent> deserializer =
            new JacksonJsonDeserializer<>(CompletedTransactionEvent.class, false);

    public CompletedTransactionListener(CompletedTransactionHandler handler) {
        this.handler = handler;
    }

    @KafkaListener(topics = "${app.kafka.completed-topic}")
    public void onMessage(ConsumerRecord<String, byte[]> record) {
        // Decode here so the error handler still receives the original Kafka value.
        if (record.value() == null) {
            throw new InvalidTransactionEventException("Transaction event payload is required (null Kafka value)");
        }
        CompletedTransactionEvent event;
        try {
            event = deserializer.deserialize(record.topic(), record.value());
        } catch (SerializationException exception) {
            Throwable cause = exception.getCause();
            throw new InvalidTransactionEventException("Cannot decode transaction event JSON: "
                    + (cause == null ? exception.getMessage() : cause.getMessage()), exception);
        }
        handler.handle(event);
    }
}
