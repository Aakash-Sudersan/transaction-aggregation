package com.example.transactionaggregation.persistence.redis;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Currency;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;

/** Redis reader for the rolling aggregate. See README.md for the storage contract. */
@Component
public final class RedisAggregateReader {
    private static final int MAX_ATTEMPTS = 3;
    private static final RedisScript<List> READ_PREFIXES =
            RedisScript.of(new ClassPathResource("redis/read-minute-prefixes.lua"), List.class);

    private final StringRedisTemplate redis;
    private final Clock clock;
    private final LongSupplier redisEpochMinute;
    private final String admissionType;

    @Autowired
    public RedisAggregateReader(StringRedisTemplate redis, Clock clock,
                                @Value("${app.kafka.admission.timestamp-type}") String admissionType) {
        this(redis, clock, () -> RedisMinuteBucket.epochMinute(redis.execute(
                (RedisCallback<Long>) connection -> connection.serverCommands().time(TimeUnit.SECONDS))), admissionType);
    }

    public RedisAggregateReader(StringRedisTemplate redis, Clock clock) {
        this(redis, clock, (String) null);
    }

    RedisAggregateReader(StringRedisTemplate redis, Clock clock, LongSupplier redisEpochMinute) {
        this(redis, clock, redisEpochMinute, null);
    }

    private RedisAggregateReader(StringRedisTemplate redis, Clock clock, LongSupplier redisEpochMinute,
                                 String admissionType) {
        this.redis = redis;
        this.clock = clock;
        this.redisEpochMinute = redisEpochMinute;
        this.admissionType = admissionType;
    }

    /**
     * Returns the nominal UTC bounds, canonical totals, and latest included ingestion time.
     * The captured window end also serves as the calculation time.
     */
    public Result currentAggregate() {
        return currentAggregate(RedisAggregateNamespace.LEGACY);
    }

    /** Reads only the authoritative serving generation and revalidates it before returning. */
    public Result currentActiveAggregate() {
        try {
            var coordination = new RedisRebuildCoordination(redis);
            var generation = coordination.requireReadyGeneration(admissionType);
            Result result = currentAggregate(generation);
            if (!generation.equals(coordination.requireReadyGeneration(admissionType))) {
                throw new RedisAggregateUnavailableException("Redis aggregate generation changed during read");
            }
            return result;
        } catch (RuntimeException exception) {
            throw new RedisAggregateUnavailableException("Redis active aggregate read failed", exception);
        }
    }

    /** Reads the rolling aggregate for the selected generation. */
    public Result currentAggregate(RedisAggregateNamespace namespace) {
        Objects.requireNonNull(namespace, "namespace");
        try {
            for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
                Instant windowEnd = clock.instant();
                Instant windowStart = windowEnd.minus(RedisMinuteBucket.WINDOW);
                Instant endMinute = windowEnd.truncatedTo(ChronoUnit.MINUTES);
                long expectedMinute = RedisMinuteBucket.epochMinute(endMinute.getEpochSecond());
                if (redisEpochMinute.getAsLong() != expectedMinute) {
                    continue;
                }

                List<Object> summaries = readSummaries(namespace, windowStart.truncatedTo(ChronoUnit.MINUTES), endMinute);
                List<?> prefixes = windowEnd.equals(endMinute) ? List.of() : readPrefixes(namespace, endMinute, windowEnd);
                if (redisEpochMinute.getAsLong() == expectedMinute) {
                    return summarize(windowStart, windowEnd, summaries, prefixes);
                }
            }
        } catch (DataAccessException exception) {
            throw new RedisAggregateUnavailableException("Redis aggregate read failed", exception);
        }
        throw new RedisAggregateUnavailableException("Redis minute did not match the read window in three attempts");
    }

    private List<Object> readSummaries(RedisAggregateNamespace namespace, Instant firstMinute, Instant endMinute) {
        return redis.executePipelined((RedisCallback<Void>) connection -> {
            var hashes = connection.hashCommands();
            for (Instant minute = firstMinute; minute.isBefore(endMinute); minute = minute.plus(1, ChronoUnit.MINUTES)) {
                hashes.hGetAll(redis.getStringSerializer().serialize(RedisMinuteBucket.summaryKey(namespace, minute)));
            }
            return null;
        });
    }

    private List<?> readPrefixes(RedisAggregateNamespace namespace, Instant endMinute, Instant windowEnd) {
        String cutoff = RedisMinuteBucket.offset(endMinute, windowEnd);
        List<String> prefixes = new ArrayList<>();
        // Each selected prefix differs from the cutoff first at a smaller digit.
        for (int i = 0; i < cutoff.length(); i++) {
            String sharedDigits = cutoff.substring(0, i);
            for (char digit = '0'; digit < cutoff.charAt(i); digit++) {
                prefixes.add(sharedDigits + digit);
            }
        }
        return redis.execute(READ_PREFIXES,
                List.of(RedisMinuteBucket.summaryKey(namespace, endMinute), RedisMinuteBucket.prefixKey(namespace, endMinute)),
                prefixes.toArray());
    }

    private static Result summarize(Instant windowStart, Instant windowEnd, List<Object> summaries, List<?> prefixes) {
        Totals totals = new Totals();
        for (Object summary : summaries) {
            ((Map<?, ?>) summary).forEach((currency, value) -> totals.include((String) currency, (String) value));
        }
        for (int i = 0; i < prefixes.size(); i += 2) {
            totals.include((String) prefixes.get(i), (String) prefixes.get(i + 1));
        }
        return totals.result(windowStart, windowEnd);
    }

    private static final class Totals {
        private final Map<String, BigInteger> minorUnits = new TreeMap<>();
        private String latest = "";

        void include(String currency, String value) {
            int separator = value.indexOf('|');
            minorUnits.merge(currency, new BigInteger(value.substring(0, separator)), BigInteger::add);
            String ingestedAt = value.substring(separator + 1);
            if (ingestedAt.compareTo(latest) > 0) {
                latest = ingestedAt;
            }
        }

        Result result(Instant windowStart, Instant windowEnd) {
            Map<String, String> totals = new LinkedHashMap<>();
            minorUnits.forEach((currency, amount) -> {
                int scale = Currency.getInstance(currency).getDefaultFractionDigits();
                totals.put(currency, new BigDecimal(amount, scale).stripTrailingZeros().toPlainString());
            });
            Instant lastUpdatedAt = latest.isEmpty() ? null : RedisMinuteBucket.decodeTimestamp(latest);
            return new Result(windowStart, windowEnd, lastUpdatedAt, Collections.unmodifiableMap(totals));
        }
    }

    public record Result(Instant windowStart, Instant windowEnd, Instant lastUpdatedAt, Map<String, String> totals) {}
}
