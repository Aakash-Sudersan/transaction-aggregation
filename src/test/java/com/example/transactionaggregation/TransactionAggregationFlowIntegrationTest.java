package com.example.transactionaggregation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.math.BigInteger;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import com.example.transactionaggregation.ingestion.CompletedTransactionHandler;
import com.example.transactionaggregation.ingestion.ConflictingTransactionException;
import com.example.transactionaggregation.persistence.redis.RedisMinuteBucketWriter;
import com.example.transactionaggregation.persistence.redis.RedisRebuildCoordination;
import com.example.transactionaggregation.persistence.redis.RedisMinuteBucketWriter.AppendResult;
import com.example.transactionaggregation.persistence.redis.RedisWriteFailedException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.support.LoggingProducerListener;
import org.springframework.kafka.support.ProducerListener;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@Testcontainers(disabledWithoutDocker = true)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "app.kafka.admission.timestamp-type=CreateTime",
        "app.kafka.listener.enabled=true",
        "app.kafka.rebuild.enabled=false",
        "app.kafka.completed-topic=completed-transactions"
})
class TransactionAggregationFlowIntegrationTest {
    private static final String COMPLETED_TOPIC = "completed-transactions";
    private static final String DEAD_LETTER_TOPIC = COMPLETED_TOPIC + ".DLT";
    private static final String GROUP_ID = "transaction-aggregation-it-" + UUID.randomUUID();
    private static final JsonMapper JSON = new JsonMapper();
    private static final String AMBIGUOUS_KEY_PREFIX = "ambiguous-write-";
    private static final ConcurrentLinkedQueue<ConsumerRecord<?, ?>> ambiguousDeliveries = new ConcurrentLinkedQueue<>();

    @Container
    static final KafkaContainer kafka = new KafkaContainer(
            DockerImageName.parse("apache/kafka-native:3.8.0"));

    @Container
    static final GenericContainer<?> redis = new GenericContainer<>("redis:8-alpine")
            .withExposedPorts(6379)
            .withCommand("redis-server", "--maxmemory-policy", "noeviction");

    @DynamicPropertySource
    static void configureInfrastructure(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("spring.kafka.consumer.group-id", () -> GROUP_ID);
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
    }

    @Autowired
    private TestClock clock;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private KafkaTemplate<String, Object> deadLetterKafkaTemplate;

    @MockitoSpyBean
    private RedisMinuteBucketWriter writer;

    @Autowired
    private CompletedTransactionHandler handler;

    @Autowired
    private KafkaListenerEndpointRegistry listeners;

    @LocalServerPort
    private int port;

    private String generationPrefix;

    @BeforeEach
    void clearAggregate() {
        clock.fixedTime = null;
        redisTemplate.execute((RedisCallback<Void>) connection -> {
            connection.serverCommands().flushDb();
            return null;
        });
        var coordination = new RedisRebuildCoordination(redisTemplate);
        var lease = coordination.tryAcquire(Duration.ofSeconds(30)).orElseThrow();
        assertThat(coordination.markReady(lease, Map.of(0, 0L), "CreateTime")).isTrue();
        generationPrefix = "transaction:aggregate:v1:generation:" + lease.candidate().generation() + ":";
    }

    @Test
    @Order(1)
    void retriesRedisWriteDenialWithoutCommittingOrDeadLetteringTheRecord() throws Exception {
        String key = "redis-retry-" + UUID.randomUUID();
        String failedId = key + "-failed";
        OffsetDateTime eventTimestamp = Instant.now().minusSeconds(5).atOffset(ZoneOffset.UTC);
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
                kafka.getBootstrapServers()))) {
            ensureDeadLetterTopic(admin);
            TopicPartition deadLetterPartition = new TopicPartition(DEAD_LETTER_TOPIC, 0);
            long deadLetterEnd = endOffset(admin, deadLetterPartition);
            RecordMetadata baseline = publishRawPayload(key, producerPayload(key, eventTimestamp, "12.34"));
            TopicPartition sourcePartition = new TopicPartition(baseline.topic(), baseline.partition());
            long baselineOffset = baseline.offset() + 1;
            await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
                assertThat(committedOffset(admin, sourcePartition)).isEqualTo(baselineOffset);
                assertEqualsTotal("USD", "12.34");
            });
            JsonNode original = JSON.readTree(readAggregate());
            long deniedBefore = deniedWriteCount();

            setMarkerWritePermission("-set");
            RecordMetadata failed;
            try {
                failed = publishRawPayload(key, producerPayload(failedId, eventTimestamp, "0.66"));
                assertThat(failed.partition()).isEqualTo(baseline.partition());
                assertThat(failed.offset()).isEqualTo(baselineOffset);
                await().atMost(Duration.ofSeconds(15)).until(() -> deniedWriteCount() > deniedBefore);
                // Start the observation after Redis has actually rejected the record.
                await().during(Duration.ofSeconds(6)).atMost(Duration.ofSeconds(12))
                        .pollInterval(Duration.ofMillis(250)).untilAsserted(() -> {
                            assertThat(committedOffset(admin, sourcePartition)).isEqualTo(baselineOffset);
                            assertThat(endOffset(admin, deadLetterPartition)).isEqualTo(deadLetterEnd);
                            assertThat(markerExists(failedId)).isFalse();
                            JsonNode unchanged = JSON.readTree(readAggregate());
                            assertThat(unchanged.path("totals")).isEqualTo(original.path("totals"));
                            assertThat(unchanged.path("last_updated_utc")).isEqualTo(original.path("last_updated_utc"));
                        });
                assertThat(deniedWriteCount() - deniedBefore).isGreaterThan(4);
            } finally {
                setMarkerWritePermission("+set");
            }

            await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
                assertThat(committedOffset(admin, sourcePartition)).isEqualTo(failed.offset() + 1);
                assertThat(markerExists(failedId)).isTrue();
                assertEqualsTotal("USD", "13");
                assertThat(endOffset(admin, deadLetterPartition)).isEqualTo(deadLetterEnd);
            });

            String followUp = key + "-follow-up";
            RecordMetadata next = publishRawPayload(key, producerPayload(followUp, eventTimestamp, "1.01"));
            await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
                assertThat(committedOffset(admin, sourcePartition)).isEqualTo(next.offset() + 1);
                assertEqualsTotal("USD", "14.01");
                assertThat(endOffset(admin, deadLetterPartition)).isEqualTo(deadLetterEnd);
            });
        }
    }

    @Test
    @Order(2)
    void retriesTheSameKafkaRecordAfterRedisAcceptedTheFirstAttempt() throws Exception {
        String key = AMBIGUOUS_KEY_PREFIX + UUID.randomUUID();
        String eventId = key + "-uncertain";
        Instant eventTime = Instant.now().truncatedTo(ChronoUnit.MINUTES).minusSeconds(10);
        OffsetDateTime eventTimestamp = eventTime.atOffset(ZoneOffset.UTC);
        String markerKey = generationPrefix + "event:" + eventId;
        String bucketKey = generationPrefix + "minute:" + Math.floorDiv(eventTime.getEpochSecond(), 60);
        CountDownLatch releaseFailure = new CountDownLatch(1);
        CountDownLatch releaseRetry = new CountDownLatch(1);
        CompletableFuture<ObservedAppend> firstAttempt = new CompletableFuture<>();
        CompletableFuture<ObservedAppend> retryAttempt = new CompletableFuture<>();
        AtomicInteger attempts = new AtomicInteger();

        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
                kafka.getBootstrapServers()))) {
            ensureDeadLetterTopic(admin);
            TopicPartition deadLetterPartition = new TopicPartition(DEAD_LETTER_TOPIC, 0);
            long deadLetterEnd = endOffset(admin, deadLetterPartition);
            RecordMetadata baseline = publishRawPayload(key, producerPayload(key, eventTimestamp, "12.34"));
            TopicPartition sourcePartition = new TopicPartition(baseline.topic(), baseline.partition());
            long baselineOffset = baseline.offset() + 1;
            await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
                assertThat(committedOffset(admin, sourcePartition)).isEqualTo(baselineOffset);
                assertEqualsTotal("USD", "12.34");
            });
            ambiguousDeliveries.clear();

            doAnswer(invocation -> {
                AppendResult result = (AppendResult) invocation.callRealMethod();
                Instant ingestionTime = invocation.getArgument(4);
                if (attempts.incrementAndGet() == 1) {
                    firstAttempt.complete(new ObservedAppend(result, ingestionTime));
                    assertThat(releaseFailure.await(30, TimeUnit.SECONDS)).isTrue();
                    throw new RedisWriteFailedException("Test lost the Redis write acknowledgement");
                }
                retryAttempt.complete(new ObservedAppend(result, ingestionTime));
                assertThat(releaseRetry.await(30, TimeUnit.SECONDS)).isTrue();
                return result;
            }).when(writer).appendActive(eq(eventId), any(), any(), any(), any(), anyInt(), anyLong(), eq("CreateTime"));

            // Publish exactly once. The container must redeliver this broker record itself.
            RecordMetadata uncertain = publishRawPayload(key, producerPayload(eventId, eventTimestamp, "0.66"));
            try {
                assertThat(uncertain.partition()).isEqualTo(baseline.partition());
                assertThat(uncertain.offset()).isEqualTo(baselineOffset);
                ObservedAppend first = firstAttempt.get(15, TimeUnit.SECONDS);
                assertThat(first.result()).isEqualTo(AppendResult.INSERTED);
                Instant firstIngestion = first.ingestedAt();
                assertThat(committedOffset(admin, sourcePartition)).isEqualTo(baselineOffset);
                assertThat(endOffset(admin, deadLetterPartition)).isEqualTo(deadLetterEnd);
                String marker = redisTemplate.opsForValue().get(markerKey);
                assertThat(marker).isNotNull().endsWith("|USD|66");
                String storedBucket = String.format(Locale.ROOT, "1300|%017d%09d",
                        firstIngestion.getEpochSecond() - Instant.MIN.getEpochSecond(), firstIngestion.getNano());
                assertThat(redisTemplate.opsForHash().get(bucketKey, "USD")).isEqualTo(storedBucket);
                JsonNode accepted = JSON.readTree(readAggregate());
                assertThat(accepted.path("totals").path("USD").asString()).isEqualTo("13");
                assertThat(accepted.path("last_updated_utc").asString()).isEqualTo(firstIngestion.toString());

                releaseFailure.countDown();
                ObservedAppend retry = retryAttempt.get(15, TimeUnit.SECONDS);
                assertThat(retry.result()).isEqualTo(AppendResult.DUPLICATE);
                assertThat(retry.ingestedAt()).isEqualTo(firstIngestion);
                assertThat(ambiguousDeliveries).hasSize(2).allSatisfy(record -> {
                    assertThat(record.topic()).isEqualTo(uncertain.topic());
                    assertThat(record.partition()).isEqualTo(uncertain.partition());
                    assertThat(record.offset()).isEqualTo(uncertain.offset());
                });
                assertThat(endOffset(admin, sourcePartition)).isEqualTo(uncertain.offset() + 1);
                assertThat(committedOffset(admin, sourcePartition)).isEqualTo(baselineOffset);
                assertThat(redisTemplate.opsForValue().get(markerKey)).isEqualTo(marker);
                assertThat(redisTemplate.opsForHash().get(bucketKey, "USD")).isEqualTo(storedBucket);
                assertThat(endOffset(admin, deadLetterPartition)).isEqualTo(deadLetterEnd);

                releaseRetry.countDown();
                await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                        assertThat(committedOffset(admin, sourcePartition)).isEqualTo(uncertain.offset() + 1));
                verify(writer, times(2)).appendActive(eq(eventId), any(), any(), any(), any(), anyInt(), anyLong(), eq("CreateTime"));
                JsonNode afterRetry = JSON.readTree(readAggregate());
                assertThat(afterRetry.path("totals")).isEqualTo(accepted.path("totals"));
                assertThat(afterRetry.path("last_updated_utc")).isEqualTo(accepted.path("last_updated_utc"));

                RecordMetadata next = publishRawPayload(key, producerPayload(key + "-follow-up", eventTimestamp, "1.01"));
                await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
                    assertThat(committedOffset(admin, sourcePartition)).isEqualTo(next.offset() + 1);
                    assertEqualsTotal("USD", "14.01");
                    assertThat(endOffset(admin, deadLetterPartition)).isEqualTo(deadLetterEnd);
                });
            } finally {
                releaseFailure.countDown();
                releaseRetry.countDown();
                // Drain the published record before another test clears Redis or resets the spy.
                await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                        assertThat(committedOffset(admin, sourcePartition)).isGreaterThanOrEqualTo(uncertain.offset() + 1));
            }
        } finally {
            releaseFailure.countDown();
            releaseRetry.countDown();
            ambiguousDeliveries.clear();
            // Spring resets the writer spy after the test, including when an assertion fails.
        }
    }

    @Test
    @Order(3)
    void retriesRejectedDeadLetterPublicationBeforeCommittingAndProcessingLaterRecords() throws Exception {
        String key = "dlt-retry-" + UUID.randomUUID();
        String followUpId = key + "-follow-up";
        OffsetDateTime eventTimestamp = Instant.now().minusSeconds(5).atOffset(ZoneOffset.UTC);
        byte[] malformedPayload = ("{not-json " + "x".repeat(4_096)).getBytes(StandardCharsets.UTF_8);
        ConcurrentLinkedQueue<Long> brokerRejections = new ConcurrentLinkedQueue<>();

        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
                kafka.getBootstrapServers()))) {
            ensureDeadLetterTopic(admin);
            TopicPartition deadLetterPartition = new TopicPartition(DEAD_LETTER_TOPIC, 0);
            long deadLetterEnd = endOffset(admin, deadLetterPartition);
            RecordMetadata baseline = publishRawPayload(key, producerPayload(key, eventTimestamp, "12.34"));
            awaitCommitted(admin, baseline);
            TopicPartition sourcePartition = new TopicPartition(baseline.topic(), baseline.partition());
            long baselineOffset = baseline.offset() + 1;
            assertEqualsTotal("USD", "12.34");
            JsonNode original = JSON.readTree(readAggregate());

            deadLetterKafkaTemplate.setProducerListener(new ProducerListener<>() {
                @Override
                public void onError(ProducerRecord<String, Object> record, RecordMetadata metadata,
                        Exception exception) {
                    if (DEAD_LETTER_TOPIC.equals(record.topic()) && key.equals(record.key())
                            && exception instanceof RecordTooLargeException) {
                        brokerRejections.add(System.nanoTime());
                    }
                }
            });
            ConfigResource topic = new ConfigResource(ConfigResource.Type.TOPIC, DEAD_LETTER_TOPIC);
            RecordMetadata failed = null;
            RecordMetadata followUp = null;
            try {
                // The source accepts this payload; the DLT broker rejects its record batch.
                changeDeadLetterSizeLimit(admin, topic, "1000", AlterConfigOp.OpType.SET);
                failed = publishRawPayload(key, malformedPayload);
                followUp = publishRawPayload(key, producerPayload(followUpId, eventTimestamp, "0.66"));
                assertThat(failed.partition()).isEqualTo(baseline.partition());
                assertThat(failed.offset()).isEqualTo(baselineOffset);
                assertThat(followUp.partition()).isEqualTo(baseline.partition());
                assertThat(followUp.offset()).isEqualTo(failed.offset() + 1);
                await().atMost(Duration.ofSeconds(15)).until(() -> !brokerRejections.isEmpty());
                await().during(Duration.ofSeconds(6)).atMost(Duration.ofSeconds(12))
                        .pollInterval(Duration.ofMillis(250)).untilAsserted(() -> {
                            assertThat(committedOffset(admin, sourcePartition)).isEqualTo(baselineOffset);
                            assertThat(endOffset(admin, deadLetterPartition)).isEqualTo(deadLetterEnd);
                            assertThat(markerExists(followUpId)).isFalse();
                            JsonNode unchanged = JSON.readTree(readAggregate());
                            assertThat(unchanged.path("totals")).isEqualTo(original.path("totals"));
                            assertThat(unchanged.path("last_updated_utc")).isEqualTo(original.path("last_updated_utc"));
                        });
                List<Long> observedRejections = List.copyOf(brokerRejections);
                assertThat(observedRejections).hasSizeGreaterThan(4);
                for (int i = 1; i < observedRejections.size(); i++) {
                    assertThat(observedRejections.get(i) - observedRejections.get(i - 1))
                            .isGreaterThanOrEqualTo(Duration.ofMillis(750).toNanos());
                }
            } finally {
                deadLetterKafkaTemplate.setProducerListener(new LoggingProducerListener<>());
                changeDeadLetterSizeLimit(admin, topic, null, AlterConfigOp.OpType.DELETE);
                // Drain any published records before another test clears Redis.
                if (followUp != null) {
                    awaitCommitted(admin, followUp);
                } else if (failed != null) {
                    awaitCommitted(admin, failed);
                }
            }

            assertDeadLetter(key, failed, malformedPayload, "Cannot decode transaction event JSON");
            assertThat(endOffset(admin, deadLetterPartition)).isEqualTo(deadLetterEnd + 1);
            assertThat(markerExists(followUpId)).isTrue();
            assertEqualsTotal("USD", "13");
        }
    }

    private static void changeDeadLetterSizeLimit(Admin admin, ConfigResource topic, String limit,
            AlterConfigOp.OpType operation) throws Exception {
        admin.incrementalAlterConfigs(Map.of(topic, List.of(new AlterConfigOp(
                new ConfigEntry(TopicConfig.MAX_MESSAGE_BYTES_CONFIG, limit), operation))))
                .all().get(10, TimeUnit.SECONDS);
    }

    private record ObservedAppend(AppendResult result, Instant ingestedAt) {}

    private static void ensureDeadLetterTopic(Admin admin) throws Exception {
        if (!admin.listTopics().names().get(10, TimeUnit.SECONDS).contains(DEAD_LETTER_TOPIC)) {
            admin.createTopics(List.of(new NewTopic(DEAD_LETTER_TOPIC, 1, (short) 1)))
                    .all().get(10, TimeUnit.SECONDS);
        }
    }

    private static long committedOffset(Admin admin, TopicPartition partition) throws Exception {
        var offsets = admin.listConsumerGroupOffsets(GROUP_ID).partitionsToOffsetAndMetadata()
                .get(5, TimeUnit.SECONDS);
        assertThat(offsets).containsKey(partition);
        return offsets.get(partition).offset();
    }

    private static long endOffset(Admin admin, TopicPartition partition) throws Exception {
        return admin.listOffsets(Map.of(partition, OffsetSpec.latest())).partitionResult(partition)
                .get(5, TimeUnit.SECONDS).offset();
    }

    private void setMarkerWritePermission(String permission) throws Exception {
        var result = redis.execInContainer("redis-cli", "ACL", "SETUSER", "default", permission);
        assertThat(result.getExitCode()).isZero();
        assertThat(result.getStdout().strip()).isEqualTo("OK");
    }

    private long deniedWriteCount() {
        Properties stats = redisTemplate.execute((RedisCallback<Properties>) connection ->
                connection.serverCommands().info("errorstats"));
        return Long.parseLong(stats.getProperty("errorstat_NOPERM", "count=0").substring("count=".length()));
    }

    @Test
    void duplicateIsANoOpAndConflictGoesToDeadLetterWhileValidEventsContinue() throws Exception {
        String eventId = "redelivery-" + UUID.randomUUID();
        OffsetDateTime eventTimestamp = Instant.now().minusSeconds(5).atOffset(ZoneOffset.UTC);
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
                kafka.getBootstrapServers()))) {
            ensureDeadLetterTopic(admin);
            TopicPartition deadLetterPartition = new TopicPartition(DEAD_LETTER_TOPIC, 0);
            long deadLetterEnd = endOffset(admin, deadLetterPartition);
            byte[] originalPayload = producerPayload(eventId, eventTimestamp, "12.34");
            RecordMetadata baseline = publishRawPayload(eventId, originalPayload);
            awaitCommitted(admin, baseline);
            assertEqualsTotal("USD", "12.34");
            JsonNode original = JSON.readTree(readAggregate());

            publishRawPayload(eventId, originalPayload);
            RecordMetadata equivalent = publishRawPayload(eventId, producerPayload(eventId,
                    eventTimestamp.withOffsetSameInstant(ZoneOffset.ofHours(5)), "12.3400"));
            awaitCommitted(admin, equivalent);
            assertThat(endOffset(admin, deadLetterPartition)).isEqualTo(deadLetterEnd);

            byte[] conflictPayload = """
                    {
                       "event_id": "%s", "event_timestamp": "%s",
                       "currency": "USD", "amount": "99.0000",
                       "producer_context": {"source": "checkout"}
                    }
                    """.formatted(eventId, eventTimestamp.withOffsetSameInstant(ZoneOffset.ofHours(5)))
                    .getBytes(StandardCharsets.UTF_8);
            RecordMetadata conflict = publishRawPayload(eventId, conflictPayload);
            assertDeadLetter(eventId, conflict, conflictPayload,
                    "Event ID was reused with different transaction content: " + eventId);
            awaitCommitted(admin, conflict);
            assertThat(endOffset(admin, deadLetterPartition)).isEqualTo(deadLetterEnd + 1);
            JsonNode afterRedelivery = JSON.readTree(readAggregate());
            assertThat(afterRedelivery.path("last_updated_utc")).isEqualTo(original.path("last_updated_utc"));
            assertThat(afterRedelivery.path("totals")).isEqualTo(original.path("totals"));

            String followUpId = eventId + "-follow-up";
            RecordMetadata followUp = publishRawPayload(eventId, producerPayload(followUpId, eventTimestamp, "0.66"));
            awaitCommitted(admin, followUp);
            assertEqualsTotal("USD", "13");
            assertThat(endOffset(admin, deadLetterPartition)).isEqualTo(deadLetterEnd + 1);
        }
    }

    @Test
    void rejectsExcessPrecisionFromProducerJsonAndContinuesIngesting() throws Exception {
        String eventId = "integration-" + UUID.randomUUID();
        OffsetDateTime eventTimestamp = Instant.now().minusSeconds(5).atOffset(ZoneOffset.ofHoursMinutes(5, 30));
        byte[] payload = producerPayload(eventId, eventTimestamp, "12.345");
        RecordMetadata source = publishRawPayload(eventId, payload);
        assertDeadLetter(eventId, source, payload, "Transaction amount exceeds the currency minor-unit precision");

        JsonNode empty = JSON.readTree(readAggregate());
        assertThat(empty.path("totals").isObject()).isTrue();
        assertThat(empty.path("totals").isEmpty()).isTrue();
        assertThat(empty.path("last_updated_utc").isNull()).isTrue();

        String validEventId = "integration-" + UUID.randomUUID();
        publishRawPayload(eventId, producerPayload(validEventId, eventTimestamp, "12.3400"));
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertEqualsTotal("USD", "12.34"));
    }

    @Test
    void malformedKafkaPayloadIsDeadLetteredWithItsOriginalBytes() throws Exception {
        String key = "bad-payload-" + UUID.randomUUID();
        byte[] malformedPayload = "{not-json".getBytes(StandardCharsets.UTF_8);
        RecordMetadata source = publishRawPayload(key, malformedPayload);
        assertDeadLetter(key, source, malformedPayload, "Cannot decode transaction event JSON");
        publishRawPayload(key, producerPayload(key, Instant.now().minusSeconds(5).atOffset(ZoneOffset.UTC), "1.23"));
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertEqualsTotal("USD", "1.23"));
    }

    @Test
    void rejectsIncompleteAndEmptyEventsIncludingNullKafkaValues() throws Exception {
        String key = "incomplete-" + UUID.randomUUID();
        byte[] missingTimestamp = """
                { "event_id": "%s", "currency": "USD", "amount": "12.3400", "extra": true }
                """.formatted(key).getBytes(StandardCharsets.UTF_8);
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
                kafka.getBootstrapServers()))) {
            ensureDeadLetterTopic(admin);
            TopicPartition deadLetterPartition = new TopicPartition(DEAD_LETTER_TOPIC, 0);
            long deadLetterEnd = endOffset(admin, deadLetterPartition);
            RecordMetadata incomplete = publishRawPayload(key, missingTimestamp);
            assertDeadLetter(key, incomplete, missingTimestamp, "Event timestamp is required");
            byte[] empty = new byte[0];
            RecordMetadata emptyRecord = publishRawPayload(key, empty);
            assertDeadLetter(key, emptyRecord, empty, "Cannot decode transaction event JSON");
            byte[] jsonNull = "null".getBytes(StandardCharsets.UTF_8);
            RecordMetadata nullJsonRecord = publishRawPayload(key, jsonNull);
            assertDeadLetter(key, nullJsonRecord, jsonNull, "Transaction event is required");
            RecordMetadata tombstone = publishRawPayload(key, null);
            assertDeadLetter(key, tombstone, null, "Transaction event payload is required");
            awaitCommitted(admin, tombstone);
            assertThat(JSON.readTree(readAggregate()).path("totals")).isEmpty();
            assertThat(endOffset(admin, deadLetterPartition)).isEqualTo(deadLetterEnd + 4);

            RecordMetadata valid = publishRawPayload(key,
                    producerPayload(key, Instant.now().minusSeconds(5).atOffset(ZoneOffset.UTC), "12.3400"));
            awaitCommitted(admin, valid);
            assertEqualsTotal("USD", "12.34");
            assertThat(endOffset(admin, deadLetterPartition)).isEqualTo(deadLetterEnd + 4);
        }
    }

    private static void awaitCommitted(Admin admin, RecordMetadata source) {
        TopicPartition partition = new TopicPartition(source.topic(), source.partition());
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(committedOffset(admin, partition)).isEqualTo(source.offset() + 1));
    }

    @Test
    void reportsNominalUtcBoundsAndAppliesMinuteApproximationWithAnExactUpperCutoff() throws Exception {
        // Give the phases room to complete before Redis observes the next real UTC minute.
        await().atMost(Duration.ofSeconds(40)).until(() -> Instant.now().getEpochSecond() % 60 < 30);
        Instant minute = Instant.now().truncatedTo(ChronoUnit.MINUTES);
        Instant windowEnd = minute.plusSeconds(20).plusMillis(123);
        Instant windowStart = windowEnd.minus(Duration.ofHours(24));
        Instant firstIngestion = windowEnd.minusSeconds(2);
        clock.fixedTime = firstIngestion;

        publishTransaction("expired", windowStart.minusSeconds(3), "USD", "100");
        publishTransaction("future", windowEnd.plusSeconds(30), "USD", "100");
        publishTransaction("at-ingestion-time", firstIngestion, "USD", "100");
        publishTransaction("lower-minute-slack", windowStart.minusNanos(1), "JPY", "2.000");
        publishTransaction("late-eur", windowStart, "EUR", "75.10");
        await().atMost(Duration.ofSeconds(10)).until(() -> markerExists("late-eur"));

        assertThat(markerExists("expired")).isFalse();
        assertThat(markerExists("future")).isFalse();
        assertThat(markerExists("at-ingestion-time")).isFalse();

        Instant latestIncluded = windowEnd;
        clock.fixedTime = latestIncluded;
        publishTransaction("below-upper-bound", windowEnd.minusNanos(1), "KWD", "12.3450");
        await().atMost(Duration.ofSeconds(10)).until(() -> markerExists("below-upper-bound"));

        // Publish these with a later ingestion clock, then read using the original cutoff.
        clock.fixedTime = windowEnd.plusSeconds(2);
        publishTransaction("at-upper-bound", windowEnd, "KWD", "100");
        publishTransaction("above-upper-bound", windowEnd.plusNanos(1), "KWD", "100");
        await().atMost(Duration.ofSeconds(10)).until(() -> markerExists("above-upper-bound"));
        assertThat(markerExists("at-upper-bound")).isTrue();

        clock.fixedTime = windowEnd;
        JsonNode aggregate = JSON.readTree(readAggregate());
        assertThat(aggregate.path("window_start_utc").asString()).isEqualTo(windowStart.toString());
        assertThat(aggregate.path("window_end_utc").asString()).isEqualTo(windowEnd.toString());
        assertThat(aggregate.path("calculated_at_utc").asString()).isEqualTo(windowEnd.toString());
        assertThat(aggregate.path("last_updated_utc").asString()).isEqualTo(latestIncluded.toString());
        assertThat(aggregate.path("totals")).isEqualTo(JSON.readTree("""
                {"EUR":"75.1","JPY":"2","KWD":"12.345"}
                """));
    }

    @Test
    @Order(4)
    void validRecordsRemainRetryableUntilAnAuthoritativeGenerationIsReady() throws Exception {
        String id = "fenced-" + UUID.randomUUID();
        OffsetDateTime timestamp = Instant.now().minusSeconds(5).atOffset(ZoneOffset.UTC);
        var coordination = new RedisRebuildCoordination(redisTemplate);
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
                kafka.getBootstrapServers()))) {
            RecordMetadata baseline = publishRawPayload(id, producerPayload(id, timestamp, "1.00"));
            TopicPartition partition = new TopicPartition(baseline.topic(), baseline.partition());
            long baselineEnd = baseline.offset() + 1;
            await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
                assertThat(committedOffset(admin, partition)).isEqualTo(baselineEnd);
                assertEqualsTotal("USD", "1");
            });

            redisTemplate.delete(RedisRebuildCoordination.CONTROL_KEY);
            RecordMetadata next = publishRawPayload(id, producerPayload(id + "-new", timestamp, "2.00"));
            assertThat(next.offset()).isEqualTo(baselineEnd);
            var lease = coordination.tryAcquireUnavailable(Duration.ofSeconds(30)).orElseThrow();
            try {
                await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                    assertThat(committedOffset(admin, partition)).isEqualTo(baselineEnd);
                    assertThat(requestAggregate().statusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE.value());
                });
                assertThat(writer.appendCandidate(lease, id, timestamp.toInstant(), "USD", BigInteger.valueOf(100),
                        Instant.now())).isEqualTo(AppendResult.INSERTED);
                assertThat(coordination.markReady(lease, Map.of(0, 0L), "CreateTime")).isTrue();
                await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
                    assertThat(committedOffset(admin, partition)).isEqualTo(next.offset() + 1);
                    assertEqualsTotal("USD", "3");
                });
            } finally {
                coordination.release(lease);
            }
        }
    }

    @Test
    @Order(5)
    void reassignedPartitionFencesDelayedOldInvocationsAfterLogicalMarkerExpiry() throws Exception {
        String topic = "reassignment-" + UUID.randomUUID();
        String group = "reassignment-" + UUID.randomUUID();
        Instant recent = Instant.ofEpochMilli(Instant.now().toEpochMilli()).minusSeconds(60);
        Instant old = recent.minus(Duration.ofHours(60));
        String id = "reassigned-" + UUID.randomUUID();
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
                kafka.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(10, TimeUnit.SECONDS);
            for (var record : List.of(
                    new ProducerRecord<String, Object>(topic, 0, old.plusSeconds(1).toEpochMilli(), id,
                            producerPayload(id, old.atOffset(ZoneOffset.UTC), "1")),
                    new ProducerRecord<String, Object>(topic, 0, old.plusSeconds(2).toEpochMilli(), id,
                            producerPayload(id, old.atOffset(ZoneOffset.UTC), "2")),
                    new ProducerRecord<String, Object>(topic, 0, recent.plusSeconds(1).toEpochMilli(), id,
                            producerPayload(id, recent.atOffset(ZoneOffset.UTC), "3")))) {
                deadLetterKafkaTemplate.send(record).get(10, TimeUnit.SECONDS);
            }

            Map<String, Object> config = Map.of(
                    ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                    ConsumerConfig.GROUP_ID_CONFIG, group,
                    ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                    ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
                    ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1,
                    ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 3000,
                    ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 10000,
                    ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 1000);
            try (var oldConsumer = new KafkaConsumer<>(config, new StringDeserializer(), new ByteArrayDeserializer());
                 var newConsumer = new KafkaConsumer<>(config, new StringDeserializer(), new ByteArrayDeserializer())) {
                oldConsumer.subscribe(List.of(topic));
                var delayed = nextRecord(oldConsumer);
                assertThat(delayed.offset()).isZero();

                // The old consumer stops polling while its invocation is delayed. Kafka removes it
                // after max.poll.interval.ms and the new group member gets the uncommitted record.
                newConsumer.subscribe(List.of(topic));
                var first = nextRecord(newConsumer);
                assertThat(first.offset()).isEqualTo(delayed.offset());
                handler.handle(first);
                newConsumer.commitSync();
                var conflict = nextRecord(newConsumer);
                assertThat(conflict.offset()).isEqualTo(1);
                assertThatThrownBy(() -> handler.handle(conflict)).isInstanceOf(ConflictingTransactionException.class);
                newConsumer.commitSync();
                var reused = nextRecord(newConsumer);
                assertThat(reused.offset()).isEqualTo(2);
                handler.handle(reused);
                newConsumer.commitSync();

                handler.handle(delayed);
                assertThatThrownBy(() -> handler.handle(conflict)).isInstanceOf(ConflictingTransactionException.class);
                assertEqualsTotal("USD", "3");
            }
        }
    }

    private ConsumerRecord<String, byte[]> nextRecord(KafkaConsumer<String, byte[]> consumer) {
        long deadline = System.nanoTime() + Duration.ofSeconds(25).toNanos();
        while (System.nanoTime() < deadline) {
            var records = consumer.poll(Duration.ofMillis(250));
            if (!records.isEmpty()) return records.iterator().next();
        }
        throw new AssertionError("Kafka consumer did not receive reassigned record");
    }

    @Test
    @Order(Integer.MAX_VALUE - 1)
    void incompatibleEventIdRoutingMakesServingUnavailableWithoutAcknowledgingTheRecord() throws Exception {
        String id = "route-violation-" + UUID.randomUUID();
        Instant timestamp = Instant.now().minusSeconds(3);
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
                kafka.getBootstrapServers()))) {
            listeners.stop();
            admin.createPartitions(Map.of(COMPLETED_TOPIC, NewPartitions.increaseTo(2))).all().get(10, TimeUnit.SECONDS);
            listeners.start();
            var first = deadLetterKafkaTemplate.send(new ProducerRecord<>(COMPLETED_TOPIC, 0,
                    clock.instant().toEpochMilli(), id, producerPayload(id, timestamp.atOffset(ZoneOffset.UTC), "1")))
                    .get(10, TimeUnit.SECONDS).getRecordMetadata();
            awaitCommitted(admin, first);
            assertEqualsTotal("USD", "1");
            var invalid = deadLetterKafkaTemplate.send(new ProducerRecord<>(COMPLETED_TOPIC, 1,
                    clock.instant().toEpochMilli(), id, producerPayload(id, timestamp.atOffset(ZoneOffset.UTC), "1")))
                    .get(10, TimeUnit.SECONDS).getRecordMetadata();
            await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
                assertThat(requestAggregate().statusCode()).isEqualTo(503);
                var offsets = admin.listConsumerGroupOffsets(GROUP_ID).partitionsToOffsetAndMetadata()
                        .get(5, TimeUnit.SECONDS);
                var committed = offsets.get(new TopicPartition(COMPLETED_TOPIC, 1));
                assertThat(committed == null || committed.offset() <= invalid.offset()).isTrue();
            });
        } finally {
            listeners.stop();
        }
    }

    @Test
    @Order(Integer.MAX_VALUE)
    void returnsServiceUnavailableWhenRedisCannotBeReached() throws Exception {
        redis.stop();

        HttpResponse<String> response = requestAggregate();
        assertThat(response.statusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE.value());
        JsonNode body = JSON.readTree(response.body());
        assertThat(body.path("code").asString()).isEqualTo("redis_unavailable");
        assertThat(body.path("message").asString()).isEqualTo("Aggregate data is temporarily unavailable");
        assertThat(Instant.parse(body.path("timestamp").asString())).isNotNull();
    }

    private boolean markerExists(String eventId) {
        return redisTemplate.hasKey(generationPrefix + "event:" + eventId);
    }

    private void publishTransaction(String eventId, Instant timestamp, String currency, String amount) throws Exception {
        publishRawPayload("window-test",
                producerPayload(eventId, timestamp.atOffset(ZoneOffset.UTC), currency, amount));
    }

    private static byte[] producerPayload(String eventId, OffsetDateTime timestamp, String amount) {
        return producerPayload(eventId, timestamp, "USD", amount);
    }

    private static byte[] producerPayload(String eventId, OffsetDateTime timestamp, String currency, String amount) {
        return """
                {
                  "event_id": "%s",
                  "event_timestamp": "%s",
                  "currency": "%s",
                  "amount": "%s"
                }
                """.formatted(eventId, timestamp, currency, amount).getBytes(StandardCharsets.UTF_8);
    }

    private RecordMetadata publishRawPayload(String key, byte[] payload) throws Exception {
        return deadLetterKafkaTemplate.send(new ProducerRecord<>(COMPLETED_TOPIC, null, clock.instant().toEpochMilli(),
                key, payload)).get(10, TimeUnit.SECONDS).getRecordMetadata();
    }

    private void assertEqualsTotal(String currency, String expected) throws Exception {
        assertThat(JSON.readTree(readAggregate()).path("totals").path(currency).asString()).isEqualTo(expected);
    }

    private String readAggregate() throws Exception {
        HttpResponse<String> response = requestAggregate();
        assertThat(response.statusCode()).isEqualTo(HttpStatus.OK.value());
        return response.body();
    }

    private HttpResponse<String> requestAggregate() throws Exception {
        try (HttpClient client = HttpClient.newHttpClient()) {
            return client.send(
                    HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/v1/transactions/aggregate"))
                            .timeout(Duration.ofSeconds(8))
                            .GET()
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
        }
    }

    private void assertDeadLetter(String key, RecordMetadata source, byte[] payload, String reason) {
        ConsumerRecord<String, byte[]> record = readDeadLetterRecord(key, source);
        if (payload == null) {
            assertThat(record.value()).isNull();
        } else {
            assertThat(record.value()).containsExactly(payload);
        }
        assertThat(record.key()).isEqualTo(key);
        assertThat(new String(record.headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_TOPIC).value(),
                StandardCharsets.UTF_8)).isEqualTo(source.topic());
        assertThat(ByteBuffer.wrap(record.headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_PARTITION).value())
                .getInt()).isEqualTo(source.partition());
        assertThat(ByteBuffer.wrap(record.headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_OFFSET).value())
                .getLong()).isEqualTo(source.offset());
        assertThat(new String(record.headers().lastHeader(KafkaHeaders.DLT_EXCEPTION_MESSAGE).value(),
                StandardCharsets.UTF_8)).contains(reason);
    }

    private ConsumerRecord<String, byte[]> readDeadLetterRecord(String key, RecordMetadata source) {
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
                    if (key.equals(record.key())
                            && ByteBuffer.wrap(record.headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_OFFSET).value())
                                    .getLong() == source.offset()
                            && ByteBuffer.wrap(record.headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_PARTITION).value())
                                    .getInt() == source.partition()) {
                        return record;
                    }
                }
            }
        }
        throw new AssertionError("No dead-letter record was received within 15 seconds");
    }

    @TestConfiguration
    static class IntegrationTestConfiguration {
        @Bean
        static BeanPostProcessor trackAmbiguousRecordDeliveries() {
            return new BeanPostProcessor() {
                @Override
                public Object postProcessAfterInitialization(Object bean, String beanName) {
                    if (bean instanceof ConcurrentKafkaListenerContainerFactory<?, ?> factory) {
                        factory.setRecordInterceptor((record, consumer) -> {
                            if (record.key() instanceof String key && key.startsWith(AMBIGUOUS_KEY_PREFIX)) {
                                ambiguousDeliveries.add(record);
                            }
                            return record;
                        });
                    }
                    return bean;
                }
            };
        }

        @Bean
        @Primary
        TestClock testClock() {
            return new TestClock();
        }
    }

    static final class TestClock extends Clock {
        private volatile Instant fixedTime;

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            Instant time = fixedTime;
            return time == null ? Clock.system(zone) : Clock.fixed(time, zone);
        }

        @Override
        public Instant instant() {
            Instant time = fixedTime;
            return time == null ? Instant.now() : time;
        }
    }
}
