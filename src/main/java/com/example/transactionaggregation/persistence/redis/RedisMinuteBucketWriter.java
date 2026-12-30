package com.example.transactionaggregation.persistence.redis;

import java.math.BigInteger;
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
     * Applies an eligible event once while its bucket is retained.
     * Callers must supply validated fields and a positive amount in minor units.
     */
    public AppendResult append(String eventId, Instant eventTimestamp, String currencyCode,
                          BigInteger minorUnits, Instant ingestedAt) {
        if (eventTimestamp.isBefore(ingestedAt.minus(RedisMinuteBucket.WINDOW)) || !eventTimestamp.isBefore(ingestedAt)) {
            return AppendResult.SKIPPED;
        }

        Instant minute = eventTimestamp.truncatedTo(ChronoUnit.MINUTES);
        long expiresAt = minute.plus(1, ChronoUnit.MINUTES).plus(RedisMinuteBucket.WINDOW).toEpochMilli();
        String amount = minorUnits.toString();
        String fingerprint = RedisMinuteBucket.encodeTimestamp(eventTimestamp) + "|" + currencyCode + "|" + amount;
        Long result = redis.execute(APPEND,
                List.of(RedisMinuteBucket.summaryKey(minute), RedisMinuteBucket.prefixKey(minute),
                        "transaction:aggregate:v1:event:" + eventId),
                currencyCode, amount, RedisMinuteBucket.encodeTimestamp(ingestedAt),
                RedisMinuteBucket.offset(minute, eventTimestamp), Long.toString(expiresAt), fingerprint);
        return switch (Math.toIntExact(Objects.requireNonNull(result, "Redis did not return a write result"))) {
            case 0 -> AppendResult.SKIPPED;
            case 1 -> AppendResult.INSERTED;
            case 2 -> AppendResult.DUPLICATE;
            case 3 -> AppendResult.CONFLICT;
            default -> throw new IllegalStateException("Unexpected Redis write result: " + result);
        };
    }

    public enum AppendResult {
        INSERTED, DUPLICATE, CONFLICT, SKIPPED
    }
}
