package com.example.transactionaggregation.persistence.redis;

import java.math.BigInteger;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Objects;

import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

/** Standalone writer for validated transactions. See README.md for the Redis storage contract. */
public final class RedisMinuteBucketWriter {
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
     * Applies one delivery and returns whether it was included. The event ID is reserved for
     * the retry-safe write contract. Callers must supply a positive amount in minor units.
     */
    public boolean append(String eventId, Instant eventTimestamp, String currencyCode,
                          BigInteger minorUnits, Instant ingestedAt) {
        if (eventTimestamp.isBefore(ingestedAt.minus(RedisMinuteBucket.WINDOW)) || !eventTimestamp.isBefore(ingestedAt)) {
            return false;
        }

        Instant minute = eventTimestamp.truncatedTo(ChronoUnit.MINUTES);
        long expiresAt = minute.plus(1, ChronoUnit.MINUTES).plus(RedisMinuteBucket.WINDOW).toEpochMilli();
        Long applied = redis.execute(APPEND, List.of(RedisMinuteBucket.summaryKey(minute), RedisMinuteBucket.prefixKey(minute)),
                currencyCode, minorUnits.toString(), RedisMinuteBucket.encodeTimestamp(ingestedAt),
                RedisMinuteBucket.offset(minute, eventTimestamp), Long.toString(expiresAt));
        return Objects.requireNonNull(applied, "Redis did not return a write result for event " + eventId) == 1L;
    }
}
