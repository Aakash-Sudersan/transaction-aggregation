package com.example.transactionaggregation.ingestion;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;

import com.example.transactionaggregation.persistence.redis.RedisWriteFailedException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeConfigsOptions;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.record.TimestampType;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Component;

/** Validates the configured trusted timestamp source before using it as durable admission time. */
@Component
public class KafkaAdmissionPolicy {
    private final KafkaAdmin kafkaAdmin;
    private final String topic;
    private final String timestampType;
    private final TimestampType expectedType;
    private final Clock clock;
    private final Duration maxFutureSkew;

    public KafkaAdmissionPolicy(KafkaAdmin kafkaAdmin,
                                @Value("${app.kafka.completed-topic}") String topic,
                                @Value("${app.kafka.admission.timestamp-type}") String timestampType,
                                Clock clock,
                                @Value("${app.kafka.admission.max-future-skew}") Duration maxFutureSkew) {
        this.kafkaAdmin = kafkaAdmin;
        this.topic = topic;
        this.timestampType = timestampType;
        this.expectedType = switch (timestampType) {
            case "LogAppendTime" -> TimestampType.LOG_APPEND_TIME;
            case "CreateTime" -> TimestampType.CREATE_TIME;
            default -> throw new IllegalArgumentException("Unsupported Kafka admission timestamp type: " + timestampType);
        };
        this.clock = clock;
        if (maxFutureSkew.isNegative()) {
            throw new IllegalArgumentException("Kafka admission future clock skew must be nonnegative");
        }
        this.maxFutureSkew = maxFutureSkew;
    }

    public String timestampType() {
        return timestampType;
    }

    public void verifyTopic(Duration timeout) {
        Admin admin = Admin.create(kafkaAdmin.getConfigurationProperties());
        try {
            var resource = new ConfigResource(ConfigResource.Type.TOPIC, topic);
            var options = new DescribeConfigsOptions().timeoutMs(Math.toIntExact(timeout.toMillis()));
            var config = admin.describeConfigs(List.of(resource), options).all()
                    .get(timeout.toMillis(), TimeUnit.MILLISECONDS).get(resource);
            if (config == null || config.get(TopicConfig.MESSAGE_TIMESTAMP_TYPE_CONFIG) == null
                    || !timestampType.equals(config.get(TopicConfig.MESSAGE_TIMESTAMP_TYPE_CONFIG).value())) {
                throw new RedisWriteFailedException("Completed topic does not use trusted timestamp type "
                        + timestampType);
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new RedisWriteFailedException("Interrupted validating completed topic timestamp type", interrupted);
        } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException failure) {
            throw new RedisWriteFailedException("Cannot verify completed topic timestamp type", failure);
        } finally {
            admin.close(timeout);
        }
    }

    public Instant admissionTime(ConsumerRecord<?, byte[]> record) {
        if (record.timestamp() < 0 || record.timestampType() != expectedType) {
            throw new RedisWriteFailedException("Completed transaction has missing or incompatible Kafka admission timestamp");
        }
        Instant admission = Instant.ofEpochMilli(record.timestamp());
        if (admission.isAfter(clock.instant().plus(maxFutureSkew))) {
            throw new RedisWriteFailedException("Completed transaction Kafka admission timestamp is ahead of the trusted clock");
        }
        return admission;
    }
}
