package com.example.transactionaggregation.ingestion;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import com.example.transactionaggregation.application.CompletedTransactionMapper;
import com.example.transactionaggregation.domain.CompletedTransaction;
import com.example.transactionaggregation.domain.InvalidTransactionEventException;
import com.example.transactionaggregation.persistence.redis.RedisMinuteBucketWriter;
import com.example.transactionaggregation.persistence.redis.RedisMinuteBucketWriter.CandidateRecord;
import com.example.transactionaggregation.persistence.redis.RedisRebuildCoordination;
import com.example.transactionaggregation.persistence.redis.RedisWriteFailedException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Recovers an unavailable aggregate independently of live consumer group offsets. */
@Component
@EnableScheduling
@ConditionalOnProperty(name = {"app.kafka.listener.enabled", "app.kafka.rebuild.enabled"}, havingValue = "true")
public class CompletedTransactionRebuild {
    private static final Logger log = LoggerFactory.getLogger(CompletedTransactionRebuild.class);
    private static final Duration LEASE = Duration.ofSeconds(30);
    private static final Duration RENEW_INTERVAL = Duration.ofSeconds(5);
    private static final Duration DEADLINE = Duration.ofMinutes(10);
    private static final Duration KAFKA_TIMEOUT = Duration.ofSeconds(2);

    private final RedisRebuildCoordination coordination;
    private final RedisMinuteBucketWriter writer;
    private final CompletedTransactionReplayInput input;
    private final CompletedTransactionMapper mapper;

    public CompletedTransactionRebuild(RedisRebuildCoordination coordination, RedisMinuteBucketWriter writer,
                                       CompletedTransactionReplayInput input, CompletedTransactionMapper mapper) {
        this.coordination = coordination;
        this.writer = writer;
        this.input = input;
        this.mapper = mapper;
    }

    @Scheduled(fixedDelayString = "${app.kafka.rebuild.retry-delay:1000}")
    public void recoverUnavailable() {
        RedisRebuildCoordination.Lease lease = null;
        boolean promoted = false;
        try {
            lease = coordination.tryAcquireUnavailable(LEASE).orElse(null);
            if (lease == null) return;
            Attempt attempt = new Attempt(lease);
            Map<TopicPartition, Long> boundary;
            try (var cursor = input.open(KAFKA_TIMEOUT)) {
                attempt.requireHistory(cursor);
                attempt.drain(cursor);
                attempt.verifyHistory();
                attempt.check();
                boundary = cursor.recaptureEndOffsets();
                attempt.drain(cursor);
                attempt.check();
                cursor.verifyBoundary();
            }
            attempt.check();
            Map<Integer, Long> coverage = boundary.entrySet().stream().collect(Collectors.toUnmodifiableMap(
                    entry -> entry.getKey().partition(), Map.Entry::getValue));
            if (!coordination.markReady(lease, coverage)) {
                throw new RedisWriteFailedException("Rebuild promotion lost lease");
            }
            promoted = true;
            log.info("Recovered Redis aggregate generation {} after {} ms through {}",
                    lease.candidate().generation(), Duration.ofNanos(System.nanoTime() - attempt.started).toMillis(),
                    coverage);
        } catch (RuntimeException exception) {
            log.warn("Aggregate recovery attempt failed; a subsequent attempt will use a fresh candidate", exception);
        } finally {
            if (lease != null && !promoted) {
                try {
                    coordination.release(lease);
                } catch (RuntimeException exception) {
                    log.warn("Could not release aggregate rebuild lease; it will expire", exception);
                }
            }
        }
    }

    private final class Attempt {
        private final RedisRebuildCoordination.Lease lease;
        private final long started = System.nanoTime();
        private long renewed = started;
        private final Instant historyCutoff = Instant.now().minus(Duration.ofHours(72));
        private final Set<TopicPartition> unverifiedHistory = new HashSet<>();

        private Attempt(RedisRebuildCoordination.Lease lease) {
            this.lease = lease;
        }

        private void check() {
            long now = System.nanoTime();
            if (Thread.currentThread().isInterrupted() || now - started >= DEADLINE.toNanos()) {
                throw new RedisWriteFailedException("Aggregate recovery deadline or cancellation reached");
            }
            if (now - renewed >= RENEW_INTERVAL.toNanos()) {
                if (!coordination.renew(lease, LEASE)) {
                    throw new RedisWriteFailedException("Aggregate recovery lost its lease");
                }
                renewed = now;
            }
        }

        private void requireHistory(CompletedTransactionReplayInput.Cursor cursor) {
            cursor.beginningOffsets().forEach((partition, start) -> {
                if (start != 0) unverifiedHistory.add(partition);
            });
        }

        private void verifyHistory() {
            if (!unverifiedHistory.isEmpty()) {
                throw new IllegalStateException("Cannot establish enough retained history for " + unverifiedHistory);
            }
        }

        private void drain(CompletedTransactionReplayInput.Cursor cursor) {
            while (!cursor.isComplete()) {
                check();
                List<CandidateRecord> batch = new ArrayList<>();
                for (var record : cursor.readBatch()) {
                    check();
                    var partition = new TopicPartition(record.topic(), record.partition());
                    if (unverifiedHistory.remove(partition)
                            && CompletedTransactionRecord.admissionTime(record).isAfter(historyCutoff)) {
                        throw new IllegalStateException("Retained history begins too recently for " + partition);
                    }
                    CandidateRecord candidate = project(record);
                    if (candidate != null) batch.add(candidate);
                }
                check();
                writer.appendCandidateBatch(lease, batch);
            }
        }

        private CandidateRecord project(ConsumerRecord<byte[], byte[]> record) {
            final CompletedTransaction transaction;
            try {
                transaction = mapper.toDomain(CompletedTransactionRecord.decode(record));
            } catch (InvalidTransactionEventException invalid) {
                // Live consumption owns DLT publication and source offset acknowledgement.
                return null;
            }
            return new CandidateRecord(transaction.eventId(), transaction.eventTimestamp(),
                    transaction.currencyCode(), transaction.amountMinorUnits(),
                    CompletedTransactionRecord.admissionTime(record), record.partition(), record.offset());
        }
    }
}
