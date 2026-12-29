package com.example.transactionaggregation.ingestion;

import java.util.Map;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class CompletedTopicConfiguration {
    static final long RETENTION_MS = 7L * 24 * 60 * 60 * 1000;

    @Bean
    NewTopic completedTransactionsTopic(@Value("${app.kafka.completed-topic}") String topic) {
        return TopicBuilder.name(topic).partitions(1).replicas(1)
                .config("retention.ms", Long.toString(RETENTION_MS)).build();
    }
}
