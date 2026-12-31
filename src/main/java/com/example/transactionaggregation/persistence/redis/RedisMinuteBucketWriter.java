package com.example.transactionaggregation.persistence.redis;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Objects;

import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.connection.ReturnType;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

/** Redis writer for validated transactions. See README.md for the Redis storage contract. */
@Component
public final class RedisMinuteBucketWriter {
    private static final Duration MARKER_RETENTION = Duration.ofHours(48);
    private static final DefaultRedisScript<Long> APPEND = new DefaultRedisScript<>();

    static {
        APPEND.setLocation(new ClassPathResource("redis/append-minute-bucket.lua"));
        APPEND.setResultType(Long.class);
    }

    private final StringRedisTemplate redis;
    private final RedisRebuildCoordination coordination;

    public RedisMinuteBucketWriter(StringRedisTemplate redis) {
        this.redis = redis;
        this.coordination = new RedisRebuildCoordination(redis);
    }

    /**
     * Applies an eligible event once while its event marker is retained.
     * Callers must supply validated fields and a positive amount in minor units.
     */
    public AppendResult append(String eventId, Instant eventTimestamp, String currencyCode,
                               BigInteger minorUnits, Instant ingestedAt) {
        return append(RedisAggregateNamespace.LEGACY, eventId, eventTimestamp, currencyCode, minorUnits, ingestedAt);
    }

    /** Applies an eligible event within the selected generation, including its deduplication marker. */
    public AppendResult append(RedisAggregateNamespace namespace, String eventId, Instant eventTimestamp,
                               String currencyCode, BigInteger minorUnits, Instant ingestedAt) {
        return append(namespace, "storage", "", eventId, eventTimestamp, currencyCode, minorUnits, ingestedAt);
    }

    public AppendResult appendActive(String eventId, Instant eventTimestamp, String currencyCode,
                                     BigInteger minorUnits, Instant ingestedAt) {
        return appendActive(eventId, eventTimestamp, currencyCode, minorUnits, ingestedAt, -1, -1);
    }

    public AppendResult appendActive(String eventId, Instant eventTimestamp, String currencyCode,
                                     BigInteger minorUnits, Instant ingestedAt, int partition, long offset) {
        return appendActive(eventId, eventTimestamp, currencyCode, minorUnits, ingestedAt, partition, offset, null);
    }

    public AppendResult appendActive(String eventId, Instant eventTimestamp, String currencyCode,
                                     BigInteger minorUnits, Instant ingestedAt, int partition, long offset,
                                     String admissionType) {
        RedisAggregateNamespace namespace;
        try {
            namespace = coordination.requireReadyGeneration(admissionType);
        } catch (RuntimeException exception) {
            throw new RedisWriteFailedException("Cannot select ready aggregate generation", exception);
        }
        return append(namespace, "active", "", eventId, eventTimestamp, currencyCode, minorUnits, ingestedAt, partition, offset);
    }

    AppendResult appendActive(RedisAggregateNamespace namespace, String eventId, Instant eventTimestamp,
                              String currencyCode, BigInteger minorUnits, Instant ingestedAt) {
        return append(namespace, "active", "", eventId, eventTimestamp, currencyCode, minorUnits, ingestedAt);
    }

    public AppendResult appendCandidate(RedisRebuildCoordination.Lease lease, String eventId,
                                       Instant eventTimestamp, String currencyCode, BigInteger minorUnits,
                                       Instant ingestedAt) {
        return append(lease.candidate(), "candidate", lease.token().toString(), eventId, eventTimestamp,
                currencyCode, minorUnits, ingestedAt);
    }

    private AppendResult append(RedisAggregateNamespace namespace, String role, String token, String eventId,
                                Instant eventTimestamp, String currencyCode, BigInteger minorUnits, Instant ingestedAt) {
        return append(namespace, role, token, eventId, eventTimestamp, currencyCode, minorUnits, ingestedAt, -1, -1);
    }

    private AppendResult append(RedisAggregateNamespace namespace, String role, String token, String eventId,
                                Instant eventTimestamp, String currencyCode, BigInteger minorUnits, Instant ingestedAt,
                                int partition, long recordOffset) {
        ScriptInvocation invocation = prepare(namespace, role, token, eventId, eventTimestamp, currencyCode,
                minorUnits, ingestedAt, partition, recordOffset);
        return invocation == null ? AppendResult.SKIPPED : execute(invocation);
    }

    /** Writes a bounded replay batch in cursor order. Every individual script checks the live lease. */
    public void appendCandidateBatch(RedisRebuildCoordination.Lease lease, List<CandidateRecord> records) {
        if (records.isEmpty()) return;
        if (records.size() > 500) throw new IllegalArgumentException("Candidate batch exceeds replay poll limit");
        List<ScriptInvocation> invocations = records.stream().map(record ->
                prepare(lease.candidate(), "candidate", lease.token().toString(), record.eventId(),
                        record.eventTimestamp(), record.currencyCode(), record.minorUnits(), record.admissionTime(),
                        record.partition(), record.offset())).toList();
        try {
            String sha = redis.execute((RedisCallback<String>) connection -> connection.scriptingCommands()
                    .scriptLoad(APPEND.getScriptAsString().getBytes(StandardCharsets.UTF_8)));
            if (sha == null) throw new RedisWriteFailedException("Missing aggregate script SHA");
            List<Object> results = redis.executePipelined((RedisCallback<Void>) connection -> {
                for (ScriptInvocation invocation : invocations) {
                    connection.scriptingCommands().evalSha(sha, ReturnType.INTEGER,
                            invocation.keys().size(), invocation.serialized());
                }
                return null;
            });
            if (results.size() != invocations.size()) {
                throw new RedisWriteFailedException("Incomplete Redis candidate batch result");
            }
            for (Object result : results) {
                if (!(result instanceof Long value)) {
                    throw new RedisWriteFailedException("Unexpected Redis candidate batch result: " + result);
                }
                decode(value);
            }
        } catch (RuntimeException exception) {
            throw new RedisWriteFailedException("Redis candidate batch failed", exception);
        }
    }

    public record CandidateRecord(String eventId, Instant eventTimestamp, String currencyCode, BigInteger minorUnits,
                                  Instant admissionTime, int partition, long offset) {
        public CandidateRecord {
            if (partition < 0 || offset < 0) throw new IllegalArgumentException("Invalid Kafka record position");
        }
    }

    private ScriptInvocation prepare(RedisAggregateNamespace namespace, String role, String token, String eventId,
                                     Instant eventTimestamp, String currencyCode, BigInteger minorUnits,
                                     Instant ingestedAt, int partition, long recordOffset) {
        Objects.requireNonNull(namespace, "namespace");
        boolean ignored = eventTimestamp.isBefore(ingestedAt.minus(RedisMinuteBucket.WINDOW))
                || !eventTimestamp.isBefore(ingestedAt);
        if (ignored && partition < 0) {
            if (role.equals("storage")) {
                return null;
            }
            // Even ignored valid records require current authority before the listener can acknowledge.
            List<String> keys = new ArrayList<>(Collections.nCopies(4, RedisRebuildCoordination.CONTROL_KEY));
            keys.add(RedisRebuildCoordination.OFFSET_STATE_KEY);
            return new ScriptInvocation(keys,
                    "", "", "", "", "", "", "", role, namespace.generation(), token, "true");
        }

        String partitionText = Integer.toString(partition);
        String recordPosition = String.format(Locale.ROOT, "%019d", recordOffset);
        if (ignored) {
            List<String> keys = recordKeys(namespace, eventId,
                    new ArrayList<>(Collections.nCopies(3, RedisRebuildCoordination.CONTROL_KEY)));
            return new ScriptInvocation(keys, "", "", "", "", "", "", "", role, namespace.generation(), token, "true",
                    partitionText, recordPosition, Long.toString(ingestedAt.toEpochMilli()));
        }
        Instant minute = eventTimestamp.truncatedTo(ChronoUnit.MINUTES);
        long bucketExpiresAt = minute.plus(1, ChronoUnit.MINUTES).plus(RedisMinuteBucket.WINDOW).toEpochMilli();
        // Round up to Redis's millisecond precision so the marker lasts at least 48 hours.
        long markerExpiresAt = eventTimestamp.plus(MARKER_RETENTION).plusNanos(999_999).toEpochMilli();
        String amount = minorUnits.toString();
        String fingerprint = RedisMinuteBucket.encodeTimestamp(eventTimestamp) + "|" + currencyCode + "|" + amount;
        List<String> keys = new ArrayList<>(List.of(RedisMinuteBucket.summaryKey(namespace, minute),
                RedisMinuteBucket.prefixKey(namespace, minute), RedisMinuteBucket.markerKey(namespace, eventId)));
        if (partition >= 0) {
            keys = recordKeys(namespace, eventId, keys);
        } else if (!role.equals("storage")) {
            keys.add(RedisRebuildCoordination.CONTROL_KEY);
            keys.add(RedisRebuildCoordination.OFFSET_STATE_KEY);
        }
        return new ScriptInvocation(keys,
                currencyCode, amount, RedisMinuteBucket.encodeTimestamp(ingestedAt),
                RedisMinuteBucket.offset(minute, eventTimestamp), Long.toString(bucketExpiresAt),
                Long.toString(markerExpiresAt), fingerprint, role, namespace.generation(), token, "false",
                partitionText, recordPosition, Long.toString(ingestedAt.toEpochMilli()));
    }

    private List<String> recordKeys(RedisAggregateNamespace namespace, String eventId,
                                    List<String> keys) {
        keys.add(RedisRebuildCoordination.CONTROL_KEY);
        keys.add(namespace.keyPrefix() + "history:" + eventId);
        keys.add(RedisRebuildCoordination.OFFSET_STATE_KEY);
        keys.add(namespace.keyPrefix() + "route:" + eventId);
        return keys;
    }

    private record ScriptInvocation(List<String> keys, String... arguments) {
        byte[][] serialized() {
            byte[][] values = new byte[keys.size() + arguments.length][];
            int index = 0;
            for (String key : keys) values[index++] = key.getBytes(StandardCharsets.UTF_8);
            for (String argument : arguments) values[index++] = argument.getBytes(StandardCharsets.UTF_8);
            return values;
        }
    }

    private AppendResult execute(ScriptInvocation invocation) {
        Long result;
        try {
            result = redis.execute(APPEND, invocation.keys(), (Object[]) invocation.arguments());
        } catch (RuntimeException exception) {
            throw new RedisWriteFailedException("Redis aggregate write failed", exception);
        }
        return decode(result);
    }

    private AppendResult decode(Long result) {
        if (result == null || result < Integer.MIN_VALUE || result > Integer.MAX_VALUE) {
            throw new RedisWriteFailedException("Unexpected Redis write result: " + result);
        }
        return switch (result.intValue()) {
            case 0 -> AppendResult.SKIPPED;
            case 1 -> AppendResult.INSERTED;
            case 2 -> AppendResult.DUPLICATE;
            case 3 -> AppendResult.CONFLICT;
            case 4 -> throw new RedisWriteFailedException("Redis aggregate generation write was fenced");
            case 5 -> throw new RedisWriteFailedException("Incompatible event-ID partition or admission order");
            default -> throw new RedisWriteFailedException("Unexpected Redis write result: " + result);
        };
    }

    public enum AppendResult {
        INSERTED, DUPLICATE, CONFLICT, SKIPPED
    }
}
