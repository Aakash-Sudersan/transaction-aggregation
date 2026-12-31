package com.example.transactionaggregation.persistence.redis;

import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Objects;

import org.springframework.core.io.ClassPathResource;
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

    public RedisMinuteBucketWriter(StringRedisTemplate redis) {
        this.redis = redis;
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
        Objects.requireNonNull(namespace, "namespace");
        if (eventTimestamp.isBefore(ingestedAt.minus(RedisMinuteBucket.WINDOW)) || !eventTimestamp.isBefore(ingestedAt)) {
            return AppendResult.SKIPPED;
        }

        Instant minute = eventTimestamp.truncatedTo(ChronoUnit.MINUTES);
        long bucketExpiresAt = minute.plus(1, ChronoUnit.MINUTES).plus(RedisMinuteBucket.WINDOW).toEpochMilli();
        // Round up to Redis's millisecond precision so the marker lasts at least 48 hours.
        long markerExpiresAt = eventTimestamp.plus(MARKER_RETENTION).plusNanos(999_999).toEpochMilli();
        String amount = minorUnits.toString();
        String fingerprint = RedisMinuteBucket.encodeTimestamp(eventTimestamp) + "|" + currencyCode + "|" + amount;
        Long result;
        try {
            result = redis.execute(APPEND,
                    List.of(RedisMinuteBucket.summaryKey(namespace, minute), RedisMinuteBucket.prefixKey(namespace, minute),
                            RedisMinuteBucket.markerKey(namespace, eventId)),
                    currencyCode, amount, RedisMinuteBucket.encodeTimestamp(ingestedAt),
                    RedisMinuteBucket.offset(minute, eventTimestamp), Long.toString(bucketExpiresAt),
                    Long.toString(markerExpiresAt), fingerprint);
        } catch (RuntimeException exception) {
            throw new RedisWriteFailedException("Redis aggregate write failed", exception);
        }
        if (result == null || result < Integer.MIN_VALUE || result > Integer.MAX_VALUE) {
            throw new RedisWriteFailedException("Unexpected Redis write result: " + result);
        }
        return switch (result.intValue()) {
            case 0 -> AppendResult.SKIPPED;
            case 1 -> AppendResult.INSERTED;
            case 2 -> AppendResult.DUPLICATE;
            case 3 -> AppendResult.CONFLICT;
            default -> throw new RedisWriteFailedException("Unexpected Redis write result: " + result);
        };
    }

    public enum AppendResult {
        INSERTED, DUPLICATE, CONFLICT, SKIPPED
    }
}
