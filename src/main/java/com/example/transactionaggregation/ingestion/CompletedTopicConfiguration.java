package com.example.transactionaggregation.ingestion;

import java.util.Map;
import java.util.Optional;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class CompletedTopicConfiguration {
    @Bean
    NewTopic completedTransactionTopic(@Value("${app.kafka.completed-topic}") String topic,
                                       @Value("${app.kafka.admission.timestamp-type}") String timestampType) {
        return new NewTopic(topic, Optional.empty(), Optional.empty()).configs(Map.of(
                TopicConfig.RETENTION_MS_CONFIG, "604800000",
                TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE,
                TopicConfig.RETENTION_BYTES_CONFIG, "-1",
                TopicConfig.MESSAGE_TIMESTAMP_TYPE_CONFIG, timestampType));
    }
}
