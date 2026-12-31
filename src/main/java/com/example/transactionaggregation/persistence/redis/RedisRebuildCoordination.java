package com.example.transactionaggregation.persistence.redis;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

/** Persistent control state and distributed lease for aggregate rebuilds on one Redis primary. */
public final class RedisRebuildCoordination {
    public static final String CONTROL_KEY = "transaction:aggregate:v1:control";
    public static final Duration MAX_LEASE = Duration.ofMinutes(10);
    private static final DefaultRedisScript<String> CONTROL = new DefaultRedisScript<>();

    static {
        CONTROL.setLocation(new ClassPathResource("redis/rebuild-control.lua"));
        CONTROL.setResultType(String.class);
    }

    private final StringRedisTemplate redis;

    public RedisRebuildCoordination(StringRedisTemplate redis) {
        this.redis = Objects.requireNonNull(redis);
    }

    /** Every attempt allocates a fresh candidate and token. A live lease prevents acquisition. */
    public Optional<Lease> tryAcquire(Duration ttl) {
        Lease lease = new Lease(new RedisAggregateNamespace(UUID.randomUUID().toString()), UUID.randomUUID());
        return transition("acquire", lease, leaseMillis(ttl)) ? Optional.of(lease) : Optional.empty();
    }

    /** Extends a still-live lease from Redis server time. Expired leases cannot be revived. */
    public boolean renew(Lease lease, Duration ttl) {
        return transition("renew", lease, leaseMillis(ttl));
    }

    /** Abandons this candidate, leaving the aggregate unavailable until a successful rebuild. */
    public boolean release(Lease lease) {
        return transition("release", lease, 0);
    }

    /**
     * Fenced readiness transition for a caller that has established replay completion and catch-up.
     * The lease is consumed. The caller must coordinate this with the live ingestion handoff.
     */
    public boolean markReady(Lease lease) {
        return transition("ready", lease, 0);
    }

    /** Snapshot for observation only. Use the same Lua operation as a guarded write for authorization. */
    public State inspect() {
        String result = execute("inspect", "", "", "0");
        if (result.equals("missing")) {
            return new State(Status.UNINITIALIZED, null, null, null);
        }
        String[] fields = result.split("\\|", -1);
        RedisAggregateNamespace generation = new RedisAggregateNamespace(fields[1]);
        if (fields[0].equals("ready")) {
            return new State(Status.READY, generation, null, null);
        }
        if (fields[2].isEmpty()) {
            return new State(Status.REBUILDING, generation, null, null);
        }
        return new State(Status.REBUILDING, generation, new Lease(generation, UUID.fromString(fields[2])),
                Instant.ofEpochMilli(Long.parseLong(fields[3])));
    }

    private boolean transition(String action, Lease lease, long ttlMillis) {
        String result = execute(action, lease.candidate().generation(), lease.token().toString(), Long.toString(ttlMillis));
        return switch (result) {
            case "1" -> true;
            case "0" -> false;
            default -> throw new RedisWriteFailedException("Unexpected Redis coordination result: " + result);
        };
    }

    private String execute(String action, String generation, String token, String ttl) {
        String result = redis.execute(CONTROL, List.of(CONTROL_KEY), action, generation, token, ttl);
        if (result == null) {
            throw new RedisWriteFailedException("Missing Redis coordination result");
        }
        return result;
    }

    private static long leaseMillis(Duration ttl) {
        Objects.requireNonNull(ttl, "ttl");
        if (ttl.compareTo(Duration.ofMillis(1)) < 0 || ttl.compareTo(MAX_LEASE) > 0) {
            throw new IllegalArgumentException("Lease duration must be between 1 millisecond and 10 minutes");
        }
        return ttl.toMillis();
    }

    public record Lease(RedisAggregateNamespace candidate, UUID token) {
        public Lease {
            Objects.requireNonNull(candidate, "candidate");
            Objects.requireNonNull(token, "token");
            if (candidate.equals(RedisAggregateNamespace.LEGACY)) {
                throw new IllegalArgumentException("Legacy generation cannot be a rebuild candidate");
            }
        }
    }

    public enum Status { UNINITIALIZED, REBUILDING, READY }

    /** Generation is absent when uninitialized; owner and expiry are present only for a live lease. */
    public record State(Status status, RedisAggregateNamespace generation, Lease owner, Instant expiresAt) {
        public boolean owns(Lease lease) {
            return owner != null && owner.equals(lease);
        }
    }
}
