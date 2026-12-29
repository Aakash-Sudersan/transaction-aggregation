package com.example.transactionaggregation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.nio.charset.StandardCharsets;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.function.Predicate;
import java.util.Properties;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import com.example.transactionaggregation.ingestion.CompletedTransactionEvent;
import com.example.transactionaggregation.ingestion.KafkaAggregateRebuilder;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpStatus;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "app.kafka.listener.enabled=true",
        "app.kafka.completed-topic=completed-transactions"
})
class TransactionAggregationFlowIntegrationTest {
    private static final String COMPLETED_TOPIC = "completed-transactions";
    private static final String DEAD_LETTER_TOPIC = COMPLETED_TOPIC + ".DLT";
    private static final String GROUP_ID = "transaction-aggregation-it-" + UUID.randomUUID();

    @Container
    static final GenericContainer<?> redis = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

    @Container
    static final KafkaContainer kafka = new KafkaContainer(
            DockerImageName.parse("apache/kafka-native:3.8.0"));

    @DynamicPropertySource
    static void configureInfrastructure(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("spring.kafka.consumer.group-id", () -> GROUP_ID);
    }

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private KafkaTemplate<String, Object> deadLetterKafkaTemplate;

    @Autowired
    private KafkaAggregateRebuilder rebuilder;

    @LocalServerPort
    private int port;

    @BeforeEach
    void clearLedger() {
        redisTemplate.getConnectionFactory().getConnection().serverCommands().flushDb();
    }

    @Test
    void publishedTransactionIsAggregatedAndConflictingRedeliveryGoesToDeadLetterTopic() throws Exception {
        String eventId = "integration-" + UUID.randomUUID();
        Instant eventTimestamp = Instant.now().minusSeconds(5);
        CompletedTransactionEvent original = event(eventId, eventTimestamp, "12.34");

        deadLetterKafkaTemplate.send(COMPLETED_TOPIC, original).get(10, TimeUnit.SECONDS);
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertEqualsTotal("USD", "12.34"));

        deadLetterKafkaTemplate.send(COMPLETED_TOPIC, original).get(10, TimeUnit.SECONDS);
        deadLetterKafkaTemplate.send(COMPLETED_TOPIC, event(eventId, eventTimestamp, "99.00"))
                .get(10, TimeUnit.SECONDS);

        ConsumerRecord<String, byte[]> conflictingDeadLetter = readDeadLetterRecord(value ->
                new String(value, StandardCharsets.UTF_8).contains(eventId));
        assertThat(new String(conflictingDeadLetter.value(), StandardCharsets.UTF_8))
                .contains(eventId)
                .contains("99.00");
        Header conflictReason = conflictingDeadLetter.headers().lastHeader("kafka_dlt-exception-message");
        assertThat(conflictReason).isNotNull();
        assertThat(new String(conflictReason.value(), StandardCharsets.UTF_8))
                .contains("Event ID was reused with different transaction content")
                .contains(eventId);
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertEqualsTotal("USD", "12.34"));
    }

    @Test
    void rebuildReplaysWindowIntoReadyNamespaceAndPromotesItForServing() throws Exception {
        String id = "rebuild-" + UUID.randomUUID();
        deadLetterKafkaTemplate.send(COMPLETED_TOPIC, event(id, Instant.now().minusSeconds(4), "8.19"))
                .get(10, TimeUnit.SECONDS);

        String namespace = rebuilder.rebuild();

        assertThat(redisTemplate.opsForValue().get("transaction:namespace:" + namespace + ":ready"))
                .isEqualTo("true");
        assertThat(redisTemplate.opsForValue().get("transaction:active-namespace")).isEqualTo(namespace);
        assertEqualsTotal("USD", "8.19");
    }

    @Test
    void redisFailureLeavesKafkaOffsetUncommittedAndRetryUpdatesExactlyOnce() throws Exception {
        String eventId = "retry-" + UUID.randomUUID();
        CompletedTransactionEvent original = event(eventId, Instant.now().minusSeconds(5), "7.25");

        redis.stop();
        long sourceOffset = deadLetterKafkaTemplate.send(COMPLETED_TOPIC, original)
                .get(10, TimeUnit.SECONDS).getRecordMetadata().offset();
        Thread.sleep(3_000);
        assertThat(committedOffset()).isLessThanOrEqualTo(sourceOffset);

        redis.start();
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            assertEqualsTotal("USD", "7.25");
            assertThat(committedOffset()).isGreaterThan(sourceOffset);
        });

        deadLetterKafkaTemplate.send(COMPLETED_TOPIC, original).get(10, TimeUnit.SECONDS);
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertEqualsTotal("USD", "7.25"));
    }

    @Test
    void deadLetterPublishFailureKeepsSourceRecordRetryableUntilDltRecovers() throws Exception {
        setDeadLetterMaxMessageBytes("1");

        byte[] malformedPayload = "{not-json-dlt-retry".getBytes(StandardCharsets.UTF_8);
        Properties producerProperties = new Properties();
        producerProperties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        producerProperties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProperties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        long sourceOffset;
        try {
            try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(producerProperties)) {
                sourceOffset = producer.send(new ProducerRecord<>(COMPLETED_TOPIC, "dlt-retry", malformedPayload))
                        .get(10, TimeUnit.SECONDS).offset();
            }

            Thread.sleep(5_000);
            assertThat(committedOffset()).isLessThanOrEqualTo(sourceOffset);
            assertThat(hasDeadLetterValue(value -> java.util.Arrays.equals(value, malformedPayload))).isFalse();
        } finally {
            setDeadLetterMaxMessageBytes(null);
        }

        ConsumerRecord<String, byte[]> recoveredDeadLetter = readDeadLetterRecord(
                value -> java.util.Arrays.equals(value, malformedPayload));
        assertThat(recoveredDeadLetter.value()).containsExactly(malformedPayload);
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(committedOffset()).isGreaterThan(sourceOffset));
    }

    @Test
    void malformedKafkaPayloadIsDeadLetteredWithItsOriginalBytes() throws Exception {
        byte[] malformedPayload = "{not-json".getBytes(StandardCharsets.UTF_8);
        Properties producerProperties = new Properties();
        producerProperties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        producerProperties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProperties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(producerProperties)) {
            producer.send(new ProducerRecord<>(COMPLETED_TOPIC, "bad-payload", malformedPayload))
                    .get(10, TimeUnit.SECONDS);
        }

        ConsumerRecord<String, byte[]> deadLetter = readDeadLetterRecord(
                value -> java.util.Arrays.equals(value, malformedPayload));
        assertThat(deadLetter.value()).containsExactly(malformedPayload);
        Header failureReason = deadLetter.headers().lastHeader("kafka_dlt-exception-message");
        assertThat(failureReason).isNotNull();
        assertThat(new String(failureReason.value(), StandardCharsets.UTF_8)).isNotBlank();

        byte[] incompletePayload = ("{\"event_id\":\"incomplete-" + UUID.randomUUID()
                + "\",\"currency\":\"USD\",\"amount\":\"4.00\"}")
                .getBytes(StandardCharsets.UTF_8);
        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(producerProperties)) {
            producer.send(new ProducerRecord<>(COMPLETED_TOPIC, "incomplete-payload", incompletePayload))
                    .get(10, TimeUnit.SECONDS);
        }
        ConsumerRecord<String, byte[]> incompleteDeadLetter = readDeadLetterRecord(
                value -> java.util.Arrays.equals(value, incompletePayload));
        assertThat(incompleteDeadLetter.value()).containsExactly(incompletePayload);
        Header incompleteReason = incompleteDeadLetter.headers().lastHeader("kafka_dlt-exception-message");
        assertThat(incompleteReason).isNotNull();
        assertThat(new String(incompleteReason.value(), StandardCharsets.UTF_8))
                .contains("Event timestamp is required");

        String validEventId = "after-malformed-" + UUID.randomUUID();
        deadLetterKafkaTemplate.send(COMPLETED_TOPIC,
                event(validEventId, Instant.now().minusSeconds(5), "3.50")).get(10, TimeUnit.SECONDS);
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertEqualsTotal("USD", "3.50"));
    }

    private void assertEqualsTotal(String currency, String expected) throws Exception {
        HttpResponse<String> response = HttpClient.newHttpClient().send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/v1/transactions/aggregate"))
                        .GET()
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(HttpStatus.OK.value());
        assertThat(response.body()).contains("\"" + currency + "\":\"" + expected + "\"");
    }

    private void setDeadLetterMaxMessageBytes(String value) throws Exception {
        Properties properties = new Properties();
        properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, DEAD_LETTER_TOPIC);
        try (AdminClient admin = AdminClient.create(properties)) {
            if (value != null) {
                try {
                    admin.createTopics(List.of(new NewTopic(DEAD_LETTER_TOPIC, 1, (short) 1)
                            .configs(Map.of("max.message.bytes", value)))).all().get(10, TimeUnit.SECONDS);
                } catch (java.util.concurrent.ExecutionException exception) {
                    if (!(exception.getCause() instanceof org.apache.kafka.common.errors.TopicExistsException)) {
                        throw exception;
                    }
                }
                admin.incrementalAlterConfigs(Map.of(resource, List.of(new AlterConfigOp(
                        new ConfigEntry("max.message.bytes", value), AlterConfigOp.OpType.SET))))
                        .all().get(10, TimeUnit.SECONDS);
            } else {
                admin.incrementalAlterConfigs(Map.of(resource, List.of(new AlterConfigOp(
                        new ConfigEntry("max.message.bytes", ""), AlterConfigOp.OpType.DELETE))))
                        .all().get(10, TimeUnit.SECONDS);
            }
        }
    }

    private boolean hasDeadLetterValue(Predicate<byte[]> matches) {
        Properties consumerProperties = new Properties();
        consumerProperties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        consumerProperties.put(ConsumerConfig.GROUP_ID_CONFIG, "dlt-check-now-" + UUID.randomUUID());
        consumerProperties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProperties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(
                consumerProperties, new StringDeserializer(), new ByteArrayDeserializer())) {
            consumer.subscribe(List.of(DEAD_LETTER_TOPIC));
            Instant deadline = Instant.now().plusSeconds(2);
            while (Instant.now().isBefore(deadline)) {
                for (ConsumerRecord<String, byte[]> record : consumer.poll(Duration.ofMillis(250))) {
                    if (record.value() != null && matches.test(record.value())) return true;
                }
            }
        }
        return false;
    }

    private ConsumerRecord<String, byte[]> readDeadLetterRecord(Predicate<byte[]> matches) {
        Properties consumerProperties = new Properties();
        consumerProperties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        consumerProperties.put(ConsumerConfig.GROUP_ID_CONFIG, "dlt-check-" + UUID.randomUUID());
        consumerProperties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProperties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(
                consumerProperties, new StringDeserializer(), new ByteArrayDeserializer())) {
            consumer.subscribe(java.util.List.of(DEAD_LETTER_TOPIC));
            Instant deadline = Instant.now().plusSeconds(15);
            while (Instant.now().isBefore(deadline)) {
                for (ConsumerRecord<String, byte[]> record : consumer.poll(Duration.ofMillis(250))) {
                    if (record.value() != null && matches.test(record.value())) {
                        return record;
                    }
                }
            }
        }
        throw new AssertionError("No dead-letter record was received within 15 seconds");
    }

    private long committedOffset() throws Exception {
        Properties properties = new Properties();
        properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        try (AdminClient admin = AdminClient.create(properties)) {
            var offsets = admin.listConsumerGroupOffsets(GROUP_ID).partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS);
            return offsets.getOrDefault(new TopicPartition(COMPLETED_TOPIC, 0),
                    new org.apache.kafka.clients.consumer.OffsetAndMetadata(0L)).offset();
        }
    }

    private static CompletedTransactionEvent event(String eventId, Instant timestamp, String amount) {
        return new CompletedTransactionEvent(
                eventId,
                timestamp.atOffset(java.time.ZoneOffset.UTC),
                "USD",
                new java.math.BigDecimal(amount));
    }
}
