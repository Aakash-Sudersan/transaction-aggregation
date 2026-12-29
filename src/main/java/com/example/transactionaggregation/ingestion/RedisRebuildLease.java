package com.example.transactionaggregation.ingestion;

import java.time.Duration;
import java.util.List;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

/** Redis-backed owner lease; each state transition checks the unique rebuild token. */
@Component
public class RedisRebuildLease {
    static final String LOCK_KEY = "transaction:rebuild-lock";
    static final String MARKER_KEY = "transaction:rebuilding-namespace";
    static final Duration LEASE_DURATION = Duration.ofSeconds(30);
    private static final DefaultRedisScript<Long> RENEW = new DefaultRedisScript<>("""
            if redis.call('GET', KEYS[1]) ~= ARGV[1] or redis.call('GET', KEYS[2]) ~= ARGV[1] then return 0 end
            redis.call('PEXPIRE', KEYS[1], ARGV[2]); return 1
            """, Long.class);
    private static final DefaultRedisScript<Long> MARK = new DefaultRedisScript<>("""
            if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
            redis.call('SET', KEYS[2], ARGV[1]); return 1
            """, Long.class);
    private static final DefaultRedisScript<Long> PROMOTE = new DefaultRedisScript<>("""
            if redis.call('GET', KEYS[1]) ~= ARGV[1] or redis.call('GET', KEYS[2]) ~= ARGV[1] then return 0 end
            redis.call('SET', KEYS[3], ARGV[1]); redis.call('SET', KEYS[4], 'true'); redis.call('DEL', KEYS[1]); return 1
            """, Long.class);
    private static final DefaultRedisScript<Long> RELEASE = new DefaultRedisScript<>("""
            if redis.call('GET', KEYS[1]) == ARGV[1] then redis.call('DEL', KEYS[1]) end
            if redis.call('GET', KEYS[2]) == ARGV[1] then redis.call('DEL', KEYS[2]) end
            return 1
            """, Long.class);

    private final StringRedisTemplate redis;

    public RedisRebuildLease(StringRedisTemplate redis) {
        this.redis = redis;
    }

    public boolean acquire(String token) {
        return Boolean.TRUE.equals(redis.opsForValue().setIfAbsent(LOCK_KEY, token, LEASE_DURATION));
    }

    public boolean markRebuilding(String token) {
        return Long.valueOf(1).equals(redis.execute(MARK, List.of(LOCK_KEY, MARKER_KEY), token));
    }

    public boolean renew(String token) {
        return Long.valueOf(1).equals(redis.execute(RENEW, List.of(LOCK_KEY, MARKER_KEY), token,
                Long.toString(LEASE_DURATION.toMillis())));
    }

    public boolean promote(String token) {
        return Long.valueOf(1).equals(redis.execute(PROMOTE,
                List.of(LOCK_KEY, MARKER_KEY, "transaction:active-namespace", "transaction:namespace:" + token + ":ready"), token));
    }

    public void releaseIfOwned(String token) {
        redis.execute(RELEASE, List.of(LOCK_KEY, MARKER_KEY), token);
    }
}
