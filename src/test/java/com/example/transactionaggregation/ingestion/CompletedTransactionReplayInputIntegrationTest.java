package com.example.transactionaggregation.ingestion;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

@Testcontainers(disabledWithoutDocker = true)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
        "app.kafka.admission.timestamp-type=CreateTime",
        "app.kafka.listener.enabled=false",
        "app.kafka.completed-topic=replay-input-test",
        "spring.kafka.consumer.group-id=replay-test-live-group"
})
class CompletedTransactionReplayInputIntegrationTest {
    private static final String TOPIC = "replay-input-test";
    private static final String LIVE_GROUP = "replay-test-live-group";
    private static final Duration TIMEOUT = Duration.ofSeconds(5);

    @Container
    static final KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("apache/kafka-native:3.8.0"))
            .withEnv("KAFKA_NUM_PARTITIONS", "3")
            .withEnv("KAFKA_LOG_RETENTION_MS", "3600000")
            .withEnv("KAFKA_LOG_RETENTION_BYTES", "1048576");

    @DynamicPropertySource
    static void configureKafka(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    @Autowired
    CompletedTransactionReplayInput replayInput;
    @Autowired
    ConsumerFactory<Object, Object> consumerFactory;
    @Autowired
    KafkaAdmin kafkaAdmin;
    @Autowired
    NewTopic completedTransactionTopic;

    @Test
    void createsConfiguredTopicWithRetentionAndPreservesLongerExistingRetention() throws Exception {
        try (Admin admin = admin()) {
            var description = admin.describeTopics(List.of(TOPIC)).allTopicNames().get(10, TimeUnit.SECONDS).get(TOPIC);
            assertThat(description.partitions()).hasSize(3).allSatisfy(partition ->
                    assertThat(partition.replicas()).hasSize(1));
            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, TOPIC);
            var config = admin.describeConfigs(List.of(resource)).all().get(10, TimeUnit.SECONDS).get(resource);
            assertThat(config.get(TopicConfig.RETENTION_MS_CONFIG).value()).isEqualTo("604800000");
            assertThat(config.get(TopicConfig.RETENTION_BYTES_CONFIG).value()).isEqualTo("-1");
            assertThat(config.get(TopicConfig.CLEANUP_POLICY_CONFIG).value()).isEqualTo("delete");
            assertThat(config.get(TopicConfig.MESSAGE_TIMESTAMP_TYPE_CONFIG).value()).isEqualTo("CreateTime");

            admin.incrementalAlterConfigs(Map.of(resource, List.of(new AlterConfigOp(
                    new ConfigEntry(TopicConfig.RETENTION_MS_CONFIG, "1209600000"), AlterConfigOp.OpType.SET))))
                    .all().get(10, TimeUnit.SECONDS);
            kafkaAdmin.createOrModifyTopics(completedTransactionTopic);
            config = admin.describeConfigs(List.of(resource)).all().get(10, TimeUnit.SECONDS).get(resource);
            assertThat(config.get(TopicConfig.RETENTION_MS_CONFIG).value()).isEqualTo("1209600000");
        }
    }

    @Test
    void brokerAppendTimestampIsVerifiedAndMismatchedTopicIsRejected() throws Exception {
        String topic = "trusted-clock-" + UUID.randomUUID();
        try (Admin admin = admin(); var producer = producer()) {
            var declaration = new CompletedTopicConfiguration().completedTransactionTopic(topic, "LogAppendTime");
            admin.createTopics(List.of(declaration)).all().get(10, TimeUnit.SECONDS);
            var brokerPolicy = new KafkaAdmissionPolicy(kafkaAdmin, topic, "LogAppendTime",
                    Clock.systemUTC(), Duration.ofSeconds(5));
            brokerPolicy.verifyTopic(TIMEOUT);
            var wrongPolicy = new KafkaAdmissionPolicy(kafkaAdmin, topic, "CreateTime",
                    Clock.systemUTC(), Duration.ofSeconds(5));
            assertThatThrownBy(() -> wrongPolicy.verifyTopic(TIMEOUT))
                    .isInstanceOf(com.example.transactionaggregation.persistence.redis.RedisWriteFailedException.class);
            long supplied = Instant.now().minus(Duration.ofHours(2)).toEpochMilli();
            producer.send(new ProducerRecord<>(topic, 0, supplied, null, new byte[]{1})).get(10, TimeUnit.SECONDS);
            try (var cursor = new CompletedTransactionReplayInput(consumerFactory, topic).open(TIMEOUT)) {
                var record = drain(cursor).getFirst();
                assertThat(record.timestampType()).isEqualTo(TimestampType.LOG_APPEND_TIME);
                assertThat(record.timestamp()).isGreaterThan(supplied);
                assertThat(brokerPolicy.admissionTime(record)).isEqualTo(Instant.ofEpochMilli(record.timestamp()));
            }
        }
    }

    @Test
    void readsBoundedSnapshotsAcrossPartitionsAndRecapturesWithoutChangingLiveOffsets() throws Exception {
        TopicPartition p0 = new TopicPartition(TOPIC, 0);
        TopicPartition p1 = new TopicPartition(TOPIC, 1);
        TopicPartition p2 = new TopicPartition(TOPIC, 2);
        byte[] key = {(byte) 0xff, 42};
        Instant now = Instant.now();
        long oldKafkaTimestamp = now.minus(Duration.ofDays(3)).toEpochMilli();
        byte[] payload = ("{\"event_id\":\"old-kafka-time\",\"event_timestamp\":\"" + now.minusSeconds(60)
                + "\",\"currency\":\"USD\",\"amount\":\"1.00\"}").getBytes(StandardCharsets.UTF_8);
        try (Admin admin = admin(); var producer = producer()) {
            var oldRecord = new ProducerRecord<>(TOPIC, 0, oldKafkaTimestamp, key, payload);
            oldRecord.headers().add("source", new byte[] {7});
            producer.send(oldRecord).get(10, TimeUnit.SECONDS);
            for (int i = 0; i < 510; i++) {
                producer.send(new ProducerRecord<>(TOPIC, 0, key, new byte[] {(byte) i}));
            }
            producer.send(new ProducerRecord<>(TOPIC, 1, key, null)).get(10, TimeUnit.SECONDS);
            producer.flush();
            var liveOffsets = Map.of(p0, new OffsetAndMetadata(3), p1, new OffsetAndMetadata(1));
            admin.alterConsumerGroupOffsets(LIVE_GROUP, liveOffsets).all().get(10, TimeUnit.SECONDS);

            try (var cursor = replayInput.open(TIMEOUT)) {
                assertThat(cursor.beginningOffsets()).containsExactlyInAnyOrderEntriesOf(Map.of(p0, 0L, p1, 0L, p2, 0L));
                assertThat(cursor.endOffsets()).containsExactlyInAnyOrderEntriesOf(Map.of(p0, 511L, p1, 1L, p2, 0L));
                assertThatThrownBy(cursor::recaptureEndOffsets).isInstanceOf(IllegalStateException.class);
                producer.send(new ProducerRecord<>(TOPIC, 0, key, new byte[] {1})).get(10, TimeUnit.SECONDS);
                producer.send(new ProducerRecord<>(TOPIC, 2, key, new byte[] {2})).get(10, TimeUnit.SECONDS);

                var records = drain(cursor);
                assertThat(records).hasSize(512);
                var partitionZero = records.stream().filter(record -> record.partition() == 0).toList();
                assertThat(partitionZero).hasSize(511);
                for (int i = 0; i < partitionZero.size(); i++) {
                    assertThat(partitionZero.get(i).offset()).isEqualTo(i);
                }
                var first = partitionZero.getFirst();
                assertThat(first.topic()).isEqualTo(TOPIC);
                assertThat(first.timestamp()).isEqualTo(oldKafkaTimestamp);
                assertThat(first.key()).isEqualTo(key);
                assertThat(first.value()).isEqualTo(payload);
                assertThat(first.headers().lastHeader("source").value()).containsExactly(7);
                assertThat(records.stream().filter(record -> record.partition() == 1).findFirst().orElseThrow().value()).isNull();
                assertThat(cursor.readBatch()).isEmpty();
                var originalBoundary = cursor.endOffsets();
                cursor.verifyBoundary();
                assertThat(cursor.endOffsets()).isEqualTo(originalBoundary);

                assertThat(cursor.recaptureEndOffsets()).containsExactlyInAnyOrderEntriesOf(Map.of(p0, 512L, p1, 1L, p2, 1L));
                assertThat(drain(cursor)).hasSize(2).anySatisfy(record -> {
                    assertThat(record.partition()).isZero();
                    assertThat(record.offset()).isEqualTo(511);
                    assertThat(record.value()).containsExactly(1);
                }).anySatisfy(record -> {
                    assertThat(record.partition()).isEqualTo(2);
                    assertThat(record.offset()).isZero();
                    assertThat(record.value()).containsExactly(2);
                });
                cursor.recaptureEndOffsets();
                assertThat(cursor.isComplete()).isTrue();
            }
            assertThat(admin.listConsumerGroupOffsets(LIVE_GROUP).partitionsToOffsetAndMetadata()
                    .get(10, TimeUnit.SECONDS)).containsExactlyInAnyOrderEntriesOf(liveOffsets);
        }
    }

    @Test
    void handlesEmptySnapshotsAndFailsRatherThanResettingAfterRetentionLoss() throws Exception {
        String topic = "empty-replay-" + UUID.randomUUID();
        TopicPartition partition = new TopicPartition(topic, 0);
        try (Admin admin = admin(); var producer = producer()) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(10, TimeUnit.SECONDS);
            var input = new CompletedTransactionReplayInput(consumerFactory, topic);
            assertThatThrownBy(() -> input.open(Duration.ZERO)).isInstanceOf(IllegalArgumentException.class);
            try (var cursor = input.open(TIMEOUT)) {
                assertThat(cursor.isComplete()).isTrue();
                assertThat(cursor.readBatch()).isEmpty();
                producer.send(new ProducerRecord<>(topic, 0, null, new byte[] {8})).get(10, TimeUnit.SECONDS);
                cursor.recaptureEndOffsets();
                assertThat(drain(cursor)).hasSize(1);
                producer.send(new ProducerRecord<>(topic, 0, null, new byte[] {9})).get(10, TimeUnit.SECONDS);
                cursor.recaptureEndOffsets();
                admin.deleteRecords(Map.of(partition, RecordsToDelete.beforeOffset(2))).all().get(10, TimeUnit.SECONDS);
                assertThatThrownBy(() -> drain(cursor)).isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("Unread replay range was deleted");
                cursor.close();
                assertThatThrownBy(cursor::readBatch).isInstanceOf(IllegalStateException.class);
            }
            try (var cursor = input.open(TIMEOUT)) {
                assertThat(cursor.beginningOffsets()).containsEntry(partition, 2L);
                assertThat(cursor.isComplete()).isTrue();
            }
        }
    }

    private static List<ConsumerRecord<byte[], byte[]>> drain(CompletedTransactionReplayInput.Cursor cursor) {
        List<ConsumerRecord<byte[], byte[]>> records = new ArrayList<>();
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!cursor.isComplete()) {
            assertThat(System.nanoTime()).isLessThan(deadline);
            var batch = cursor.readBatch();
            assertThat(batch.size()).isLessThanOrEqualTo(500);
            records.addAll(batch);
        }
        return records;
    }

    private static Admin admin() {
        return Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()));
    }

    private static KafkaProducer<byte[], byte[]> producer() {
        return new KafkaProducer<>(Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()),
                new ByteArraySerializer(), new ByteArraySerializer());
    }
}
