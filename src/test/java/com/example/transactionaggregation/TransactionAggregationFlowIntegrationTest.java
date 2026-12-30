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
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import com.example.transactionaggregation.ingestion.CompletedTransactionEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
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
    static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18-alpine");

    @Container
    static final KafkaContainer kafka = new KafkaContainer(
            DockerImageName.parse("apache/kafka-native:3.8.0"));

    @DynamicPropertySource
    static void configureInfrastructure(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("spring.kafka.consumer.group-id", () -> GROUP_ID);
    }

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private KafkaTemplate<String, Object> deadLetterKafkaTemplate;

    @LocalServerPort
    private int port;

    @BeforeEach
    void clearLedger() {
        jdbcTemplate.update("DELETE FROM transaction_event");
    }

    @Test
    void publishedTransactionIsAggregatedAndConflictingRedeliveryGoesToDeadLetterTopic() throws Exception {
        String eventId = "integration-" + UUID.randomUUID();
        Instant eventTimestamp = Instant.now().minusSeconds(5);
        CompletedTransactionEvent original = event(eventId, eventTimestamp, "12.34");

        deadLetterKafkaTemplate.send(COMPLETED_TOPIC, original).get(10, TimeUnit.SECONDS);
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertEqualsTotal("USD", "12.34"));

        deadLetterKafkaTemplate.send(COMPLETED_TOPIC, event(eventId, eventTimestamp, "12.3400"))
                .get(10, TimeUnit.SECONDS);
        deadLetterKafkaTemplate.send(COMPLETED_TOPIC, event(eventId, eventTimestamp, "99.00"))
                .get(10, TimeUnit.SECONDS);

        byte[] deadLetterValue = readDeadLetterValue(value ->
                new String(value, StandardCharsets.UTF_8).contains(eventId));
        assertThat(new String(deadLetterValue, StandardCharsets.UTF_8))
                .contains(eventId)
                .contains("99.00");
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertEqualsTotal("USD", "12.34"));
        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM transaction_event WHERE event_id = ?", Integer.class, eventId)).isEqualTo(1);
    }

    @Test
    void amountWithExcessMinorUnitPrecisionGoesToDeadLetterTopic() throws Exception {
        String eventId = "integration-" + UUID.randomUUID();
        deadLetterKafkaTemplate.send(COMPLETED_TOPIC, event(eventId, Instant.now().minusSeconds(5), "12.345"))
                .get(10, TimeUnit.SECONDS);

        byte[] deadLetterValue = readDeadLetterValue(value ->
                new String(value, StandardCharsets.UTF_8).contains(eventId));
        assertThat(new String(deadLetterValue, StandardCharsets.UTF_8)).contains("12.345");
        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM transaction_event WHERE event_id = ?", Integer.class, eventId)).isZero();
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

        assertThat(readDeadLetterValue(value -> java.util.Arrays.equals(value, malformedPayload)))
                .containsExactly(malformedPayload);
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

    private byte[] readDeadLetterValue(Predicate<byte[]> matches) {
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
                        return record.value();
                    }
                }
            }
        }
        throw new AssertionError("No dead-letter record was received within 15 seconds");
    }

    private static CompletedTransactionEvent event(String eventId, Instant timestamp, String amount) {
        return new CompletedTransactionEvent(
                eventId,
                timestamp.atOffset(java.time.ZoneOffset.UTC),
                "USD",
                new java.math.BigDecimal(amount));
    }
}
