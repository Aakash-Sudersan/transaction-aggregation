package com.example.transactionaggregation.ingestion;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.stereotype.Component;

/** Opens independent, manually assigned cursors over the retained completed-transaction log. */
@Component
public class CompletedTransactionReplayInput {
    private final ConsumerFactory<Object, Object> consumerFactory;
    private final String topic;

    public CompletedTransactionReplayInput(ConsumerFactory<Object, Object> consumerFactory,
            @Value("${app.kafka.completed-topic}") String topic) {
        this.consumerFactory = consumerFactory;
        this.topic = topic;
    }

    /** The timeout applies to each blocking Kafka operation, including close. */
    public Cursor open(Duration timeout) {
        if (timeout.isNegative() || timeout.isZero()) {
            throw new IllegalArgumentException("Replay timeout must be positive");
        }
        Map<String, Object> properties = new HashMap<>(consumerFactory.getConfigurationProperties());
        properties.remove(ConsumerConfig.GROUP_ID_CONFIG);
        properties.remove(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG);
        properties.remove(ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG);
        properties.put(ConsumerConfig.GROUP_PROTOCOL_CONFIG, "classic");
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
        properties.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false);
        properties.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 500);
        properties.put(ConsumerConfig.CLIENT_ID_CONFIG, "completed-transaction-replay");
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(properties);
        try {
            return new Cursor(consumer, topic, timeout);
        } catch (RuntimeException | Error failure) {
            try {
                consumer.close(timeout);
            } catch (RuntimeException closeFailure) {
                failure.addSuppressed(closeFailure);
            }
            throw failure;
        }
    }

    /** Single-threaded cursor. Discard the cursor and candidate projection if a read fails. */
    public static final class Cursor implements AutoCloseable {
        private final KafkaConsumer<byte[], byte[]> consumer;
        private final String topic;
        private final Duration timeout;
        private final Map<TopicPartition, Long> beginningOffsets;
        private final Map<TopicPartition, Long> positions;
        private Map<TopicPartition, Long> endOffsets;
        private boolean closed;

        private Cursor(KafkaConsumer<byte[], byte[]> consumer, String topic, Duration timeout) {
            this.consumer = consumer;
            this.topic = topic;
            this.timeout = timeout;
            Set<TopicPartition> partitions = partitions();
            consumer.assign(partitions);
            beginningOffsets = Map.copyOf(consumer.beginningOffsets(partitions, timeout));
            endOffsets = Map.copyOf(consumer.endOffsets(partitions, timeout));
            for (TopicPartition partition : partitions) {
                if (beginningOffsets.get(partition) > endOffsets.get(partition)) {
                    throw new IllegalStateException("Invalid retained replay range for " + partition);
                }
            }
            positions = new HashMap<>(beginningOffsets);
            positions.forEach(consumer::seek);
            pauseCompletedPartitions();
        }

        private Set<TopicPartition> partitions() {
            Set<TopicPartition> partitions = consumer.partitionsFor(topic, timeout).stream()
                    .map(info -> new TopicPartition(topic, info.partition()))
                    .collect(Collectors.toUnmodifiableSet());
            if (partitions.isEmpty()) {
                throw new IllegalStateException("No partitions found for completed topic " + topic);
            }
            return partitions;
        }

        public Map<TopicPartition, Long> beginningOffsets() {
            return beginningOffsets;
        }

        public Map<TopicPartition, Long> endOffsets() {
            return endOffsets;
        }

        public boolean isComplete() {
            return positions.equals(endOffsets);
        }

        /** Returns at most 500 records below the captured exclusive ends. An empty batch may be incomplete. */
        public List<ConsumerRecord<byte[], byte[]>> readBatch() {
            ensureOpen();
            if (isComplete()) {
                return List.of();
            }
            var activePartitions = positions.keySet().stream()
                    .filter(partition -> !positions.get(partition).equals(endOffsets.get(partition)))
                    .toList();
            var beginnings = consumer.beginningOffsets(activePartitions, timeout);
            for (TopicPartition partition : activePartitions) {
                if (beginnings.get(partition) > positions.get(partition)) {
                    throw new IllegalStateException("Unread replay range was deleted for " + partition);
                }
            }
            List<ConsumerRecord<byte[], byte[]>> records = new ArrayList<>();
            for (var record : consumer.poll(timeout)) {
                TopicPartition partition = new TopicPartition(record.topic(), record.partition());
                if (record.offset() < endOffsets.get(partition)) {
                    records.add(record);
                }
            }
            for (TopicPartition partition : activePartitions) {
                long position = consumer.position(partition, timeout);
                long end = endOffsets.get(partition);
                // Poll may fetch records beyond our boundary. Rewind so catch-up can read them.
                if (position > end) {
                    consumer.seek(partition, end);
                }
                positions.put(partition, Math.min(position, end));
            }
            pauseCompletedPartitions();
            return List.copyOf(records);
        }

        /** After draining a boundary, capture current exclusive ends and resume from the old ends. */
        public Map<TopicPartition, Long> recaptureEndOffsets() {
            ensureOpen();
            if (!isComplete()) {
                throw new IllegalStateException("Drain the current replay boundary before recapturing");
            }
            Map<TopicPartition, Long> ends = validatedEnds();
            endOffsets = Map.copyOf(ends);
            consumer.resume(positions.keySet());
            pauseCompletedPartitions();
            return endOffsets;
        }

        /** Recheck the drained boundary and topology without moving the captured end. */
        public void verifyBoundary() {
            ensureOpen();
            if (!isComplete()) {
                throw new IllegalStateException("Drain the current replay boundary before validation");
            }
            validatedEnds();
        }

        private Map<TopicPartition, Long> validatedEnds() {
            if (!partitions().equals(positions.keySet())) {
                throw new IllegalStateException("Completed topic partition set changed during replay");
            }
            Map<TopicPartition, Long> beginnings = consumer.beginningOffsets(positions.keySet(), timeout);
            Map<TopicPartition, Long> ends = consumer.endOffsets(positions.keySet(), timeout);
            for (TopicPartition partition : positions.keySet()) {
                long position = positions.get(partition);
                if (beginnings.get(partition) > position || ends.get(partition) < position) {
                    throw new IllegalStateException("Retained replay range changed for " + partition);
                }
            }
            return ends;
        }

        private void pauseCompletedPartitions() {
            consumer.pause(positions.keySet().stream()
                    .filter(partition -> positions.get(partition).equals(endOffsets.get(partition)))
                    .toList());
        }

        private void ensureOpen() {
            if (closed) {
                throw new IllegalStateException("Replay cursor is closed");
            }
        }

        @Override
        public void close() {
            if (!closed) {
                closed = true;
                consumer.close(timeout);
            }
        }
    }
}
