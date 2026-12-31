package com.example.transactionaggregation.ingestion;

import java.util.HashMap;
import java.util.Map;

import com.example.transactionaggregation.domain.InvalidTransactionEventException;
import com.example.transactionaggregation.persistence.redis.RedisWriteFailedException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class KafkaListenerConfiguration {

    @Bean
    ProducerFactory<String, Object> deadLetterProducerFactory(KafkaProperties kafkaProperties) {
        Map<Class<?>, Serializer<?>> valueSerializers = new HashMap<>();
        valueSerializers.put(byte[].class, new ByteArraySerializer());
        valueSerializers.put(Object.class, new JacksonJsonSerializer<>());
        Serializer<Object> valueSerializer = new DelegatingByTypeSerializer(valueSerializers, true);
        Map<String, Object> producerProperties = new HashMap<>();
        producerProperties.put("bootstrap.servers", kafkaProperties.getBootstrapServers());
        return new DefaultKafkaProducerFactory<>(producerProperties, new StringSerializer(), valueSerializer);
    }

    @Bean
    KafkaTemplate<String, Object> deadLetterKafkaTemplate(ProducerFactory<String, Object> deadLetterProducerFactory) {
        return new KafkaTemplate<>(deadLetterProducerFactory);
    }

    @Bean
    DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, Object> deadLetterKafkaTemplate) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                deadLetterKafkaTemplate,
                (record, exception) -> new TopicPartition(record.topic() + ".DLT", -1));
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, new FixedBackOff(1_000L, 3L));
        errorHandler.addRetryableExceptions(RedisWriteFailedException.class);
        errorHandler.setBackOffFunction((record, exception) -> isRedisWriteFailure(exception)
                ? new FixedBackOff(1_000L, FixedBackOff.UNLIMITED_ATTEMPTS)
                : null);
        errorHandler.addNotRetryableExceptions(InvalidTransactionEventException.class, ConflictingTransactionException.class);
        return errorHandler;
    }

    private static boolean isRedisWriteFailure(Throwable exception) {
        for (Throwable cause = exception; cause != null; cause = cause.getCause()) {
            if (cause instanceof RedisWriteFailedException) {
                return true;
            }
        }
        return false;
    }

    @Bean
    ConcurrentKafkaListenerContainerFactory<Object, Object> kafkaListenerContainerFactory(
            org.springframework.kafka.core.ConsumerFactory<Object, Object> consumerFactory,
            DefaultErrorHandler kafkaErrorHandler) {
        ConcurrentKafkaListenerContainerFactory<Object, Object> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setCommonErrorHandler(kafkaErrorHandler);
        factory.getContainerProperties().setAckMode(org.springframework.kafka.listener.ContainerProperties.AckMode.RECORD);
        return factory;
    }
}
