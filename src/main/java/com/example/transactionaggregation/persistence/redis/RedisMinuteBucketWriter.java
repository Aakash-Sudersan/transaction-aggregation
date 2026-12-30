package com.example.transactionaggregation.persistence.redis;

import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Locale;
import java.util.Objects;

import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

/** Standalone writer for validated transactions. See README.md for the Redis storage contract. */
public final class RedisMinuteBucketWriter {
    private static final Duration WINDOW = Duration.ofHours(24);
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
        if (eventTimestamp.isBefore(ingestedAt.minus(WINDOW)) || !eventTimestamp.isBefore(ingestedAt)) {
            return false;
        }

        Instant minute = eventTimestamp.truncatedTo(ChronoUnit.MINUTES);
        long expiresAt = minute.plus(1, ChronoUnit.MINUTES).plus(WINDOW).toEpochMilli();
        String offset = String.format(Locale.ROOT, "%011d", Duration.between(minute, eventTimestamp).toNanos());
        String key = "transaction:aggregate:v1:minute:" + minute.getEpochSecond() / 60;
        Long applied = redis.execute(APPEND, List.of(key, key + ":prefix"),
                currencyCode, minorUnits.toString(), encodeTimestamp(ingestedAt), offset, Long.toString(expiresAt));
        return Objects.requireNonNull(applied, "Redis did not return a write result for event " + eventId) == 1L;
    }

    private static String encodeTimestamp(Instant timestamp) {
        long shiftedSeconds = timestamp.getEpochSecond() - Instant.MIN.getEpochSecond();
        return String.format(Locale.ROOT, "%017d%09d", shiftedSeconds, timestamp.getNano());
    }
}
