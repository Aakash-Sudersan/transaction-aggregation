package com.example.transactionaggregation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;

import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Map;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import com.example.transactionaggregation.application.CompletedTransactionMapper;
import com.example.transactionaggregation.ingestion.CompletedTransactionReplayInput;
import com.example.transactionaggregation.ingestion.CompletedTransactionRebuild;
import com.example.transactionaggregation.ingestion.KafkaAdmissionPolicy;
import com.example.transactionaggregation.persistence.redis.RedisMinuteBucketWriter;
import com.example.transactionaggregation.persistence.redis.RedisWriteFailedException;
import com.example.transactionaggregation.persistence.redis.RedisRebuildCoordination;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.kafka.support.SendResult;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import tools.jackson.databind.json.JsonMapper;

@Testcontainers(disabledWithoutDocker = true)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "app.kafka.admission.timestamp-type=CreateTime",
        "app.kafka.listener.enabled=true", "app.kafka.rebuild.enabled=true"
})
class TransactionAggregateRecoveryIntegrationTest {
    private static final String TOPIC = "recovery-transactions";
    private static final String GROUP = "recovery-" + UUID.randomUUID();
    private static final JsonMapper JSON = new JsonMapper();

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("apache/kafka-native:3.8.0"));

    @Container
    static final GenericContainer<?> REDIS = new GenericContainer<>("redis:8-alpine")
            .withExposedPorts(6379).withCommand("redis-server", "--maxmemory-policy", "noeviction");

    @DynamicPropertySource
    static void infrastructure(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.kafka.consumer.group-id", () -> GROUP);
        registry.add("app.kafka.completed-topic", () -> TOPIC);
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
    }

    @Autowired
    RedisRebuildCoordination coordination;

    @Autowired
    StringRedisTemplate redis;

    @Autowired
    KafkaTemplate<String, Object> producer;

    @Autowired
    KafkaListenerEndpointRegistry listeners;

    @Autowired
    CompletedTransactionReplayInput replayInput;

    @Autowired
    CompletedTransactionMapper mapper;

    @Autowired
    KafkaAdmissionPolicy admissionPolicy;

    @MockitoSpyBean
    RedisMinuteBucketWriter writer;

    @LocalServerPort
    int port;

    @Test
    void recoversLostRedisWithRetainedMarkersAndRecordsArrivingDuringReplay() throws Exception {
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(response().statusCode()).isEqualTo(200));
        var original = coordination.inspect().generation();
        await().atMost(Duration.ofSeconds(45)).until(() -> Instant.now().getEpochSecond() % 60 < 30);
        Instant admission = Instant.ofEpochMilli(Instant.now().toEpochMilli()).minusSeconds(10);
        Instant boundaryEvent = Instant.now().truncatedTo(ChronoUnit.MINUTES)
                .minus(Duration.ofHours(24)).plusMillis(1);
        Instant historical = admission.minus(Duration.ofHours(30));
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()))) {
            Instant discardedTime = admission.minus(Duration.ofDays(5));
            publish("discarded-old", discardedTime, discardedTime.plusSeconds(1), "9");
            Instant retainedTime = admission.minus(Duration.ofDays(4));
            RecordMetadata retainedOld = publish("retained-old", retainedTime, retainedTime.plusSeconds(1), "9");
            publish("historical", historical, historical.plusSeconds(1), "9");
            publish("boundary", boundaryEvent, boundaryEvent.plusSeconds(1), "0.50");
            publish("future", admission.minusSeconds(1), admission.minusSeconds(2), "100");
            publish("kept", admission.minusSeconds(1), admission, "1.25");
            publish("kept", admission.minusSeconds(1), admission.plusMillis(1), "1.25");
            publish("poison-exponent", admission.minusSeconds(1), admission.plusMillis(1), "1E+2147483647");
            RecordMetadata conflict = publish("historical", admission.minusSeconds(1), admission.plusMillis(2), "100");
            awaitCommitted(admin, conflict);
            long dltEnd = dltEnd(admin);
            await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertTotals("1.75"));
            assertThat(JSON.readTree(response().body()).path("last_updated_utc").asString()).isEqualTo(admission.toString());

            var replayEntered = new CountDownLatch(1);
            var allowReplay = new CountDownLatch(1);
            var catchupEntered = new CountDownLatch(1);
            var allowCatchup = new CountDownLatch(1);
            var batches = new java.util.concurrent.atomic.AtomicInteger();
            doAnswer(invocation -> {
                if (batches.incrementAndGet() == 1) {
                    replayEntered.countDown();
                    assertThat(allowReplay.await(20, TimeUnit.SECONDS)).isTrue();
                } else if (batches.get() == 2) {
                    catchupEntered.countDown();
                    assertThat(allowCatchup.await(20, TimeUnit.SECONDS)).isTrue();
                }
                return invocation.callRealMethod();
            }).when(writer).appendCandidateBatch(any(), any());

            long started = System.nanoTime();
            redis.execute((RedisCallback<Void>) connection -> {
                connection.serverCommands().flushDb();
                return null;
            });
            try {
                assertThat(replayEntered.await(20, TimeUnit.SECONDS)).isTrue();
                assertThat(response().statusCode()).isEqualTo(503);
                var otherInstance = new RedisRebuildCoordination(redis);
                assertThat(otherInstance.tryAcquireUnavailable(Duration.ofSeconds(30))).isEmpty();
                publish("historical", admission, admission.plusMillis(3), "300");
                RecordMetadata during = publish("during", admission, admission.plusMillis(4), "2.75");
                await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(8)).untilAsserted(() -> {
                    assertThat(response().statusCode()).isEqualTo(503);
                    assertThat(committed(admin, during)).isEqualTo(conflict.offset() + 1);
                    assertThat(dltEnd(admin)).isEqualTo(dltEnd);
                });
                allowReplay.countDown();
                assertThat(catchupEntered.await(20, TimeUnit.SECONDS)).isTrue();
                RecordMetadata lateCatchup = publish("late-catchup", admission, admission.plusMillis(5), "1.50");
                await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(8)).untilAsserted(() -> {
                    assertThat(response().statusCode()).isEqualTo(503);
                    assertThat(committed(admin, lateCatchup)).isEqualTo(conflict.offset() + 1);
                });
                allowCatchup.countDown();
                var firstReady = await().atMost(Duration.ofSeconds(20)).until(this::response,
                        result -> result.statusCode() == 200);
                assertThat(JSON.readTree(firstReady.body()).path("totals")).isEqualTo(JSON.readTree("{\"USD\":\"6\"}"));
                awaitCommitted(admin, lateCatchup);
                assertThat(dltEnd(admin)).isEqualTo(dltEnd + 1);
                assertThat(coordination.inspect().generation()).isNotEqualTo(original);
                RecordMetadata laterConflict = publish("historical", admission, admission.plusMillis(6), "200");
                awaitCommitted(admin, laterConflict);
                assertThat(dltEnd(admin)).isEqualTo(dltEnd + 2);
                assertTotals("6");
                System.out.println("Recovery correctness fixture elapsed ms: "
                        + Duration.ofNanos(System.nanoTime() - started).toMillis());

                // Older truncated history passes the conservative cutoff. Lose the first owner's
                // control while it is blocked, and let an independent rebuild instance take over.
                admin.deleteRecords(Map.of(new TopicPartition(TOPIC, 0),
                        RecordsToDelete.beforeOffset(retainedOld.offset()))).all().get(10, TimeUnit.SECONDS);
                var staleEntered = new CountDownLatch(1);
                var releaseStale = new CountDownLatch(1);
                var staleResult = new CompletableFuture<Throwable>();
                doAnswer(invocation -> {
                    staleEntered.countDown();
                    assertThat(releaseStale.await(20, TimeUnit.SECONDS)).isTrue();
                    try {
                        Object result = invocation.callRealMethod();
                        staleResult.complete(null);
                        return result;
                    } catch (Throwable failure) {
                        staleResult.complete(failure);
                        throw failure;
                    }
                }).when(writer).appendCandidateBatch(any(), any());
                redis.delete(RedisRebuildCoordination.CONTROL_KEY);
                try {
                    assertThat(staleEntered.await(20, TimeUnit.SECONDS)).isTrue();
                    var stale = coordination.inspect().owner();
                    assertThat(stale).isNotNull();
                    redis.delete(RedisRebuildCoordination.CONTROL_KEY);
                    var secondRebuild = new CompletedTransactionRebuild(
                            new RedisRebuildCoordination(redis), new RedisMinuteBucketWriter(redis), replayInput, mapper, admissionPolicy);
                    secondRebuild.recoverUnavailable();
                    var winner = coordination.inspect().generation();
                    assertThat(winner).isNotEqualTo(stale.candidate());
                    assertThat(coordination.inspect().status()).isEqualTo(RedisRebuildCoordination.Status.READY);
                    assertTotals("6");
                    releaseStale.countDown();
                    assertThat(staleResult.get(10, TimeUnit.SECONDS)).isInstanceOf(RedisWriteFailedException.class);
                    assertThat(coordination.inspect().generation()).isEqualTo(winner);
                } finally {
                    releaseStale.countDown();
                }

                // A recently truncated retained log cannot establish the required history.
                admin.deleteRecords(Map.of(new TopicPartition(TOPIC, 0),
                        RecordsToDelete.beforeOffset(laterConflict.offset()))).all().get(10, TimeUnit.SECONDS);
                redis.execute((RedisCallback<Void>) connection -> {
                    connection.serverCommands().flushDb();
                    return null;
                });
                await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                    assertThat(response().statusCode()).isEqualTo(503);
                    assertThat(coordination.inspect().status()).isNotEqualTo(RedisRebuildCoordination.Status.READY);
                });
            } finally {
                allowReplay.countDown();
                allowCatchup.countDown();
            }
        }
    }

    @Test
    @EnabledIfSystemProperty(named = "rebuild.measure", matches = "true")
    void measuresRecoveryOfRetainedBacklog() throws Exception {
        int count = Integer.getInteger("rebuild.measure.count", 100_000);
        List<String> currencies = List.of("USD", "EUR", "GBP", "CAD", "AUD", "CHF", "NZD", "SGD", "HKD", "SEK");
        assertThat(count % currencies.size()).isZero();
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(response().statusCode()).isEqualTo(200));
        listeners.stop();
        Instant first = Instant.now().minus(Duration.ofHours(23)).truncatedTo(ChronoUnit.MILLIS);
        long interval = Duration.ofHours(23).minusSeconds(60).toMillis() / count;
        List<CompletableFuture<SendResult<String, Object>>> batch = new ArrayList<>(500);
        for (int i = 0; i < count; i++) {
            String id = "sample-" + i;
            Instant eventTime = first.plusMillis(i * interval);
            batch.add(producer.send(new ProducerRecord<>(TOPIC, 0, eventTime.plusMillis(1).toEpochMilli(),
                    id, payload(id, eventTime, currencies.get(i % currencies.size()), "0.01"))));
            if (batch.size() == 500 || i == count - 1) {
                for (var future : batch) future.get(20, TimeUnit.SECONDS);
                batch.clear();
            }
        }
        long started = System.nanoTime();
        var original = coordination.inspect().generation();
        redis.execute((RedisCallback<Void>) connection -> {
            connection.serverCommands().flushDb();
            return null;
        });
        await().pollInterval(Duration.ofMillis(500)).atMost(Duration.ofMinutes(10)).untilAsserted(() -> {
            assertThat(coordination.inspect().generation()).isNotEqualTo(original);
            var result = response();
            assertThat(result.statusCode()).isEqualTo(200);
            var totals = JSON.readTree(result.body()).path("totals");
            assertThat(totals.size()).isEqualTo(currencies.size());
            String expected = BigDecimal.valueOf(count / currencies.size(), 2).stripTrailingZeros().toPlainString();
            for (String currency : currencies) assertThat(totals.path(currency).asString()).isEqualTo(expected);
        });
        System.out.println("Recovery measurement: " + count + " single-partition events, "
                + Duration.ofNanos(System.nanoTime() - started).toMillis() + " ms from Redis loss to correct GET");
    }

    private RecordMetadata publish(String id, Instant eventTime, Instant admission, String amount) throws Exception {
        return producer.send(new ProducerRecord<>(TOPIC, 0, admission.toEpochMilli(), id,
                payload(id, eventTime, "USD", amount))).get(10, TimeUnit.SECONDS).getRecordMetadata();
    }

    private static byte[] payload(String id, Instant eventTime, String currency, String amount) {
        return """
                {"event_id":"%s","event_timestamp":"%s","currency":"%s","amount":"%s"}
                """.formatted(id, eventTime, currency, amount).getBytes(StandardCharsets.UTF_8);
    }

    private long dltEnd(Admin admin) throws Exception {
        var partition = new TopicPartition(TOPIC + ".DLT", 0);
        return admin.listOffsets(Map.of(partition, OffsetSpec.latest())).partitionResult(partition)
                .get(5, TimeUnit.SECONDS).offset();
    }

    private long committed(Admin admin, RecordMetadata record) throws Exception {
        var partition = new TopicPartition(record.topic(), record.partition());
        return admin.listConsumerGroupOffsets(GROUP).partitionsToOffsetAndMetadata()
                .get(5, TimeUnit.SECONDS).get(partition).offset();
    }

    private void awaitCommitted(Admin admin, RecordMetadata record) {
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(committed(admin, record))
                .isEqualTo(record.offset() + 1));
    }

    private HttpResponse<String> response() throws Exception {
        return HttpClient.newHttpClient().send(HttpRequest.newBuilder(
                URI.create("http://localhost:" + port + "/v1/transactions/aggregate")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private void assertTotals(String usd) throws Exception {
        var result = response();
        assertThat(result.statusCode()).isEqualTo(200);
        assertThat(JSON.readTree(result.body()).path("totals")).isEqualTo(
                JSON.readTree("{\"USD\":\"" + usd + "\"}"));
    }
}
