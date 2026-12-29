package com.example.transactionaggregation.ingestion;

import java.time.Clock;
import java.time.Duration;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import com.example.transactionaggregation.application.CompletedTransactionMapper;
import com.example.transactionaggregation.persistence.RedisTransactionEventRepository;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.stereotype.Service;

/** Replays the retained rolling window into a private namespace, then promotes it atomically. */
@Service
public class KafkaAggregateRebuilder {
    private static final Duration POLL_TIMEOUT = Duration.ofMillis(250);
    private final String bootstrapServers;
    private final String topic;
    private final StringRedisTemplate redis;
    private final CompletedTransactionMapper mapper;
    private final Clock clock;
    private final RedisRebuildLease lease;
    private final AtomicBoolean rebuilding = new AtomicBoolean();

    public KafkaAggregateRebuilder(@Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
            @Value("${app.kafka.completed-topic}") String topic,
            StringRedisTemplate redis, CompletedTransactionMapper mapper, Clock clock, RedisRebuildLease lease) {
        this.bootstrapServers = bootstrapServers;
        this.topic = topic;
        this.redis = redis;
        this.mapper = mapper;
        this.clock = clock;
        this.lease = lease;
    }

    /** Rebuild synchronously; concurrent rebuild requests are rejected. */
    public String rebuild() {
        if (!rebuilding.compareAndSet(false, true)) throw new IllegalStateException("A rebuild is already running");
        String namespace = "rebuild-" + UUID.randomUUID();
        boolean promoted = false;
        try {
            if (!lease.acquire(namespace)) throw new IllegalStateException("Another instance owns the aggregate rebuild lease");
            ensureLease(lease.markRebuilding(namespace));
            replayAndCatchUp(namespace);
            ensureLease(lease.renew(namespace));
            if (!lease.promote(namespace)) throw new IllegalStateException("Aggregate rebuild lease was lost before promotion");
            promoted = true;
            return namespace;
        } finally {
            if (!promoted) lease.releaseIfOwned(namespace);
            rebuilding.set(false);
        }
    }

    private void replayAndCatchUp(String namespace) {
        Properties properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, "aggregate-rebuild-" + namespace);
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class.getName());
        properties.put(JsonDeserializer.VALUE_DEFAULT_TYPE, CompletedTransactionEvent.class.getName());
        properties.put(JsonDeserializer.TRUSTED_PACKAGES, "com.example.transactionaggregation.ingestion");
        try (KafkaConsumer<String, CompletedTransactionEvent> consumer = new KafkaConsumer<>(properties)) {
            ensureLease(lease.renew(namespace));
            var partitions = consumer.partitionsFor(topic).stream()
                    .map(info -> new TopicPartition(topic, info.partition())).toList();
            consumer.assign(partitions);
            var starts = consumer.offsetsForTimes(
                    partitions.stream().collect(java.util.stream.Collectors.toMap(p -> p,
                            p -> clock.instant().minus(Duration.ofHours(24)).minus(Duration.ofMinutes(1)).toEpochMilli())));
            Map<TopicPartition, Long> beginning = consumer.beginningOffsets(partitions);
            for (TopicPartition partition : partitions) {
                var found = starts.get(partition);
                consumer.seek(partition, found == null ? beginning.get(partition) : found.offset());
            }
            RedisTransactionEventRepository target = new RedisTransactionEventRepository(redis, namespace);
            Map<TopicPartition, Long> boundary = consumer.endOffsets(partitions);
            consumeTo(consumer, target, boundary, namespace);
            // Take a second boundary after the first replay so the candidate includes traffic received during replay.
            Map<TopicPartition, Long> catchup = consumer.endOffsets(partitions);
            consumeTo(consumer, target, catchup, namespace);
        }
    }

    private void consumeTo(KafkaConsumer<String, CompletedTransactionEvent> consumer,
            RedisTransactionEventRepository target, Map<TopicPartition, Long> boundary, String namespace) {
        var earliest = clock.instant().minus(Duration.ofHours(24)).minus(Duration.ofMinutes(1));
        while (boundary.entrySet().stream().anyMatch(e -> consumer.position(e.getKey()) < e.getValue())) {
            ensureLease(lease.renew(namespace));
            for (var record : consumer.poll(POLL_TIMEOUT)) {
                if (record.offset() >= boundary.getOrDefault(record.partition(), Long.MAX_VALUE)) continue;
                try {
                    var transaction = mapper.toDomain(record.value());
                    var now = clock.instant();
                    if (!transaction.eventTimestamp().isBefore(earliest)
                            && transaction.eventTimestamp().isBefore(now)) {
                        target.insertIfAbsent(transaction, now);
                    }
                } catch (com.example.transactionaggregation.domain.InvalidTransactionEventException
                        | ConflictingTransactionException ignored) {
                    // These source records were already classified by the normal listener's dead-letter policy.
                }
            }
        }
    }

    private static void ensureLease(boolean owned) {
        if (!owned) throw new IllegalStateException("Aggregate rebuild lease ownership was lost");
    }
}
