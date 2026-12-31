package com.example.transactionaggregation.persistence.redis;

import static com.example.transactionaggregation.persistence.redis.RedisRebuildCoordination.CONTROL_KEY;
import static com.example.transactionaggregation.persistence.redis.RedisRebuildCoordination.Status.READY;
import static com.example.transactionaggregation.persistence.redis.RedisRebuildCoordination.Status.REBUILDING;
import static com.example.transactionaggregation.persistence.redis.RedisRebuildCoordination.Status.UNINITIALIZED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.connection.RedisPassword;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers(disabledWithoutDocker = true)
class RedisRebuildCoordinationTest {
    private static final Duration TTL = Duration.ofSeconds(30);

    @Container
    private static final GenericContainer<?> REDIS = new GenericContainer<>("redis:8-alpine")
            .withExposedPorts(6379)
            .withCommand("redis-server", "--maxmemory-policy", "noeviction");

    private static LettuceConnectionFactory firstConnection;
    private static LettuceConnectionFactory secondConnection;
    private static StringRedisTemplate redis;
    private static RedisRebuildCoordination first;
    private static RedisRebuildCoordination second;

    @BeforeAll
    static void connect() {
        firstConnection = connect(configuration());
        secondConnection = connect(configuration());
        redis = new StringRedisTemplate(firstConnection);
        first = new RedisRebuildCoordination(redis);
        second = new RedisRebuildCoordination(new StringRedisTemplate(secondConnection));
    }

    @AfterAll
    static void disconnect() {
        if (firstConnection != null) firstConnection.destroy();
        if (secondConnection != null) secondConnection.destroy();
    }

    @BeforeEach
    void reset() {
        redis.delete(CONTROL_KEY);
    }

    @Test
    void competingOwnersAcquireExactlyOnePersistentLease() throws Exception {
        var start = new CountDownLatch(1);
        try (var executor = Executors.newFixedThreadPool(2)) {
            var attempts = List.of(first, second).stream().map(client -> executor.submit(() -> {
                start.await();
                return client.tryAcquire(TTL);
            })).toList();
            start.countDown();
            var a = attempts.get(0).get(10, TimeUnit.SECONDS);
            var b = attempts.get(1).get(10, TimeUnit.SECONDS);
            assertThat(List.of(a, b).stream().flatMap(java.util.Optional::stream).toList()).hasSize(1);
            var winner = a.orElseGet(b::orElseThrow);
            assertThat(second.inspect().status()).isEqualTo(REBUILDING);
            assertThat(second.inspect().owns(winner)).isTrue();
            assertThat(redis.getExpire(CONTROL_KEY)).isEqualTo(-1);
        }
    }

    @Test
    void tokenAndCandidateMustBothMatchAndRenewalPreservesExclusivity() {
        var lease = first.tryAcquire(TTL).orElseThrow();
        var wrongToken = new RedisRebuildCoordination.Lease(lease.candidate(), UUID.randomUUID());
        var wrongGeneration = new RedisRebuildCoordination.Lease(new RedisAggregateNamespace("other"), lease.token());
        String original = redis.opsForValue().get(CONTROL_KEY);
        for (var wrong : List.of(wrongToken, wrongGeneration)) {
            assertThat(second.renew(wrong, TTL)).isFalse();
            assertThat(second.release(wrong)).isFalse();
            assertThat(second.markReady(wrong)).isFalse();
            assertThat(second.inspect().owns(wrong)).isFalse();
            assertThat(redis.opsForValue().get(CONTROL_KEY)).isEqualTo(original);
        }
        var oldExpiry = first.inspect().expiresAt();
        assertThat(first.renew(lease, TTL.plusSeconds(30))).isTrue();
        assertThat(second.inspect().expiresAt()).isAfter(oldExpiry);
        assertThat(second.tryAcquire(TTL)).isEmpty();
    }

    @Test
    void expiryAndReleaseNeverMakeIncompleteCandidateReady() throws Exception {
        var expired = first.tryAcquire(Duration.ofMillis(200)).orElseThrow();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (first.inspect().owner() != null && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertThat(first.inspect().status()).isEqualTo(REBUILDING);
        assertThat(first.inspect().owner()).isNull();
        assertThat(first.inspect().generation()).isEqualTo(expired.candidate());
        assertThat(first.renew(expired, TTL)).isFalse();
        assertThat(first.release(expired)).isFalse();
        assertThat(first.markReady(expired)).isFalse();
        var newOwner = second.tryAcquire(TTL).orElseThrow();
        assertThat(newOwner.candidate()).isNotEqualTo(expired.candidate());
        assertThat(newOwner.token()).isNotEqualTo(expired.token());
        String current = redis.opsForValue().get(CONTROL_KEY);
        assertThat(first.renew(expired, TTL)).isFalse();
        assertThat(first.release(expired)).isFalse();
        assertThat(first.markReady(expired)).isFalse();
        assertThat(redis.opsForValue().get(CONTROL_KEY)).isEqualTo(current);
        assertThat(second.release(newOwner)).isTrue();
        assertThat(second.inspect().status()).isEqualTo(REBUILDING);
        assertThat(second.inspect().owner()).isNull();
        assertThat(second.markReady(newOwner)).isFalse();
        assertThat(first.tryAcquire(TTL).orElseThrow().candidate()).isNotEqualTo(newOwner.candidate());
    }

    @Test
    void readyTransitionConsumesLeaseAndAcquisitionInvalidatesReadiness() {
        assertThat(first.inspect().status()).isEqualTo(UNINITIALIZED);
        var lease = first.tryAcquire(TTL).orElseThrow();
        assertThat(first.markReady(lease)).isTrue();
        assertThat(second.inspect().status()).isEqualTo(READY);
        assertThat(second.inspect().generation()).isEqualTo(lease.candidate());
        assertThat(second.inspect().owner()).isNull();
        assertThat(first.renew(lease, TTL)).isFalse();
        assertThat(first.release(lease)).isFalse();
        assertThat(first.markReady(lease)).isFalse();
        var next = second.tryAcquire(TTL).orElseThrow();
        assertThat(first.inspect().status()).isEqualTo(REBUILDING);
        assertThat(first.inspect().owns(next)).isTrue();
        assertThat(first.markReady(lease)).isFalse();
    }

    @Test
    void losingControlStateInvalidatesLeaseAndDoesNotInferReadinessFromDataKeys() {
        var lease = first.tryAcquire(TTL).orElseThrow();
        String legacyMarker = RedisAggregateNamespace.LEGACY.keyPrefix() + "event:control";
        String candidateMarker = lease.candidate().keyPrefix() + "event:control";
        redis.opsForValue().set(legacyMarker, "legacy");
        redis.opsForValue().set(candidateMarker, "candidate");
        redis.delete(CONTROL_KEY);
        assertThat(second.inspect().status()).isEqualTo(UNINITIALIZED);
        assertThat(first.renew(lease, TTL)).isFalse();
        assertThat(first.release(lease)).isFalse();
        assertThat(first.markReady(lease)).isFalse();
        assertThat(redis.hasKey(CONTROL_KEY)).isFalse();
        var next = second.tryAcquire(TTL).orElseThrow();
        assertThat(next.candidate()).isNotEqualTo(lease.candidate());
        assertThat(redis.opsForValue().get(legacyMarker)).isEqualTo("legacy");
        assertThat(redis.opsForValue().get(candidateMarker)).isEqualTo("candidate");
        assertThat(first.markReady(lease)).isFalse();
        assertThat(second.markReady(next)).isTrue();
        redis.delete(CONTROL_KEY);
        assertThat(first.inspect().status()).isEqualTo(UNINITIALIZED);
    }

    @Test
    void malformedControlAndDeniedWritesLeaveExistingStateIntact() throws Exception {
        redis.opsForValue().set(CONTROL_KEY, "corrupt");
        assertThatThrownBy(first::inspect).isInstanceOf(DataAccessException.class);
        assertThatThrownBy(() -> first.tryAcquire(TTL)).isInstanceOf(DataAccessException.class);
        assertThat(redis.opsForValue().get(CONTROL_KEY)).isEqualTo("corrupt");
        redis.delete(CONTROL_KEY);
        var lease = first.tryAcquire(TTL).orElseThrow();
        String before = redis.opsForValue().get(CONTROL_KEY);
        assertThat(REDIS.execInContainer("redis-cli", "ACL", "SETUSER", "control-reader", "on",
                ">test-password", "~*", "+@all", "-set").getStdout().trim()).isEqualTo("OK");
        var config = configuration();
        config.setUsername("control-reader");
        config.setPassword(RedisPassword.of("test-password"));
        var restrictedConnection = connect(config);
        try {
            var restricted = new RedisRebuildCoordination(new StringRedisTemplate(restrictedConnection));
            assertThat(restricted.inspect().owns(lease)).isTrue();
            assertThatThrownBy(() -> restricted.renew(lease, TTL)).isInstanceOf(DataAccessException.class);
            assertThatThrownBy(() -> restricted.release(lease)).isInstanceOf(DataAccessException.class);
            assertThatThrownBy(() -> restricted.markReady(lease)).isInstanceOf(DataAccessException.class);
            assertThat(redis.opsForValue().get(CONTROL_KEY)).isEqualTo(before);
            assertThat(first.markReady(lease)).isTrue();
            String ready = redis.opsForValue().get(CONTROL_KEY);
            assertThatThrownBy(() -> restricted.tryAcquire(TTL)).isInstanceOf(DataAccessException.class);
            assertThat(redis.opsForValue().get(CONTROL_KEY)).isEqualTo(ready);
        } finally {
            restrictedConnection.destroy();
            REDIS.execInContainer("redis-cli", "ACL", "DELUSER", "control-reader");
        }
    }

    @Test
    void invalidLeaseDurationsDoNotChangeState() {
        for (Duration invalid : List.of(Duration.ZERO, Duration.ofNanos(999_999), Duration.ofSeconds(-1),
                RedisRebuildCoordination.MAX_LEASE.plusMillis(1))) {
            assertThatThrownBy(() -> first.tryAcquire(invalid)).isInstanceOf(IllegalArgumentException.class);
        }
        assertThat(first.inspect().status()).isEqualTo(UNINITIALIZED);
    }

    private static RedisStandaloneConfiguration configuration() {
        return new RedisStandaloneConfiguration(REDIS.getHost(), REDIS.getMappedPort(6379));
    }

    private static LettuceConnectionFactory connect(RedisStandaloneConfiguration configuration) {
        var factory = new LettuceConnectionFactory(configuration);
        factory.afterPropertiesSet();
        return factory;
    }
}
