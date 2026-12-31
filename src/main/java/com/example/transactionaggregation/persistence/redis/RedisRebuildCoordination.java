package com.example.transactionaggregation.persistence.redis;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

/** Persistent control state and distributed lease for aggregate rebuilds on one Redis primary. */
@Component
public final class RedisRebuildCoordination {
    public static final String CONTROL_KEY = "transaction:aggregate:v1:control";
    static final String OFFSET_STATE_KEY = "transaction:aggregate:v1:offset-state";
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

    /** Automatic recovery must not invalidate a generation promoted by another instance. */
    public Optional<Lease> tryAcquireUnavailable(Duration ttl) {
        Lease lease = new Lease(new RedisAggregateNamespace(UUID.randomUUID().toString()), UUID.randomUUID());
        return transition("recover", lease, leaseMillis(ttl)) ? Optional.of(lease) : Optional.empty();
    }

    public RedisAggregateNamespace requireReadyGeneration() {
        return requireReadyGeneration(null);
    }

    public RedisAggregateNamespace requireReadyGeneration(String admissionType) {
        State state = inspect();
        if (state.status() != Status.READY || (admissionType != null && !admissionType.equals(state.admissionType()))) {
            throw new RedisWriteFailedException("Redis aggregate is not ready");
        }
        return state.generation();
    }

    /** Stop serving a generation after detecting incompatible source metadata. */
    public boolean invalidateReady() {
        return invalidateReady(null);
    }

    public boolean invalidateReady(RedisAggregateNamespace expected) {
        String result = execute("invalidate", expected == null ? "" : expected.generation(), "", "0");
        return switch (result) {
            case "1" -> true;
            case "0" -> false;
            default -> throw new RedisWriteFailedException("Unexpected Redis invalidation result: " + result);
        };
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

    /** Atomically publishes coverage and readiness for the drained replay boundary. */
    public boolean markReady(Lease lease, Map<Integer, Long> boundary) {
        return markReady(lease, boundary, "");
    }

    public boolean markReady(Lease lease, Map<Integer, Long> boundary, String admissionType) {
        if (!List.of("", "CreateTime", "LogAppendTime").contains(admissionType)) {
            throw new IllegalArgumentException("Invalid admission timestamp type");
        }
        List<String> args = new ArrayList<>(List.of("promote", lease.candidate().generation(),
                lease.token().toString(), "0", admissionType));
        if (boundary.isEmpty()) {
            throw new IllegalArgumentException("Replay boundary must include at least one partition");
        }
        boundary.forEach((partition, offset) -> {
            if (partition < 0 || offset < 0) {
                throw new IllegalArgumentException("Replay partition and offset must be nonnegative");
            }
            args.add(Integer.toString(partition));
            args.add(String.format(Locale.ROOT, "%019d", offset));
        });
        String result = redis.execute(CONTROL, List.of(CONTROL_KEY, OFFSET_STATE_KEY),
                args.toArray());
        return switch (Objects.requireNonNull(result, "Missing promotion result")) {
            case "1" -> true;
            case "0" -> false;
            default -> throw new RedisWriteFailedException("Unexpected Redis promotion result: " + result);
        };
    }

    /** Snapshot for observation only. Use the same Lua operation as a guarded write for authorization. */
    public State inspect() {
        String result = execute("inspect", "", "", "0");
        if (result.equals("missing")) {
            return new State(Status.UNINITIALIZED, null, null, null, null);
        }
        String[] fields = result.split("\\|", -1);
        RedisAggregateNamespace generation = new RedisAggregateNamespace(fields[1]);
        if (fields[0].equals("ready")) {
            return new State(Status.READY, generation, null, null, fields[4]);
        }
        if (fields[2].isEmpty()) {
            return new State(Status.REBUILDING, generation, null, null, null);
        }
        return new State(Status.REBUILDING, generation, new Lease(generation, UUID.fromString(fields[2])),
                Instant.ofEpochMilli(Long.parseLong(fields[3])), null);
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
        String result = redis.execute(CONTROL, List.of(CONTROL_KEY, OFFSET_STATE_KEY), action, generation, token, ttl);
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
    public record State(Status status, RedisAggregateNamespace generation, Lease owner, Instant expiresAt, String admissionType) {
        public boolean owns(Lease lease) {
            return owner != null && owner.equals(lease);
        }
    }
}
