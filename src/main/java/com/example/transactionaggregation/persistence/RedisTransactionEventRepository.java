package com.example.transactionaggregation.persistence;

import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashMap;
import java.util.Map;

import com.example.transactionaggregation.domain.CompletedTransaction;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Repository;

/** Redis-backed idempotent minute buckets. Entries preserve arbitrary precision integer totals. */
@Repository
public class RedisTransactionEventRepository implements TransactionEventRepository {
    private static final Duration RETENTION = Duration.ofHours(48);
    private static final DefaultRedisScript<Long> INSERT_SCRIPT = new DefaultRedisScript<>("""
            local old = redis.call('GET', KEYS[1])
            if old then
              if old == ARGV[1] then return 0 else return -1 end
            end
            redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[4])
            redis.call('LPUSH', KEYS[2], ARGV[2] .. '|' .. ARGV[3] .. '|' .. ARGV[6] .. '|' .. ARGV[7])
            redis.call('EXPIRE', KEYS[2], ARGV[4])
            redis.call('SADD', KEYS[3], ARGV[5])
            return 1
            """, Long.class);

    private final StringRedisTemplate redis;

    public RedisTransactionEventRepository(StringRedisTemplate redis) {
        this.redis = redis;
    }

    @Override
    public InsertResult insertIfAbsent(CompletedTransaction transaction, Instant ingestedAt) {
        BigInteger minorUnits = transaction.amountMinorUnits();
        String fingerprint = transaction.eventTimestamp() + "|" + transaction.currencyCode() + "|" + minorUnits;
        long minute = transaction.eventTimestamp().truncatedTo(ChronoUnit.MINUTES).getEpochSecond() / 60;
        String eventKey = "transaction:event:" + transaction.eventId();
        String bucketKey = bucketKey(minute, transaction.currencyCode());
        Long result = redis.execute(INSERT_SCRIPT, java.util.List.of(eventKey, bucketKey, "transaction:currencies"), fingerprint,
                minorUnits.toString(), Long.toString(ingestedAt.toEpochMilli()), Long.toString(RETENTION.toSeconds()),
                transaction.currencyCode(), Long.toString(transaction.eventTimestamp().getEpochSecond()),
                Integer.toString(transaction.eventTimestamp().getNano()));
        if (result == null || result == 0) return InsertResult.DUPLICATE;
        return result < 0 ? InsertResult.CONFLICT : InsertResult.INSERTED;
    }

    @Override
    public AggregateTotals aggregateSince(Instant windowStart, Instant windowEnd) {
        long firstMinute = windowStart.truncatedTo(ChronoUnit.MINUTES).getEpochSecond() / 60;
        long lastMinute = windowEnd.truncatedTo(ChronoUnit.MINUTES).getEpochSecond() / 60;
        Map<String, BigInteger> totals = new LinkedHashMap<>();
        Instant[] lastUpdated = {null};
        var currencies = redis.opsForSet().members("transaction:currencies");
        if (currencies == null || currencies.isEmpty()) return new AggregateTotals(totals, null);
        for (long minute = firstMinute; minute <= lastMinute; minute++) {
            for (String currency : currencies) {
                var entries = redis.opsForList().range(bucketKey(minute, currency), 0, -1);
                if (entries == null) continue;
                for (String entry : entries) {
                    String[] parts = entry.split("\\|", 4);
                    BigInteger amount = new BigInteger(parts[0]);
                    Instant updatedAt = Instant.ofEpochMilli(Long.parseLong(parts[1]));
                    Instant eventTimestamp = Instant.ofEpochSecond(Long.parseLong(parts[2]), Integer.parseInt(parts[3]));
                    if (!eventTimestamp.isBefore(windowEnd)) continue;
                    totals.merge(currency, amount, BigInteger::add);
                    if (lastUpdated[0] == null || updatedAt.isAfter(lastUpdated[0])) lastUpdated[0] = updatedAt;
                }
            }
        }
        return new AggregateTotals(totals, lastUpdated[0]);
    }

    private static String bucketKey(long minute, String currency) {
        return "transaction:minute:" + minute + ":" + currency;
    }
}
