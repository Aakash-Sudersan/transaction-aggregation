package com.example.transactionaggregation.persistence.redis;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.math.BigInteger;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers(disabledWithoutDocker = true)
class RedisAggregateReaderTest {
    @Container
    private static final GenericContainer<?> REDIS = redisContainer();

    private static LettuceConnectionFactory connectionFactory;
    private static StringRedisTemplate redis;
    private static RedisMinuteBucketWriter writer;
    private Instant minute;

    @BeforeAll
    static void connect() {
        connectionFactory = new LettuceConnectionFactory(redisConfiguration());
        connectionFactory.afterPropertiesSet();
        redis = new StringRedisTemplate(connectionFactory);
        writer = new RedisMinuteBucketWriter(redis);
    }

    @AfterAll
    static void disconnect() {
        if (connectionFactory != null) {
            connectionFactory.destroy();
        }
    }

    @BeforeEach
    void clearRedis() {
        redis.execute((RedisCallback<Void>) connection -> {
            connection.serverCommands().flushDb();
            return null;
        });
        // Keep the oldest fixture alive on real Redis regardless of the host's current minute offset.
        minute = Instant.now().truncatedTo(ChronoUnit.MINUTES).plus(2, ChronoUnit.MINUTES);
    }

    @Test
    void activeReadFailsClosedWhenReadinessIsLostOrGenerationChanges() {
        var coordination = new RedisRebuildCoordination(redis);
        Instant end = minute.plusSeconds(20);
        var reader = readerAt(end);
        assertThatThrownBy(reader::currentActiveAggregate).isInstanceOf(RedisAggregateUnavailableException.class);
        var lease = coordination.tryAcquire(Duration.ofSeconds(30)).orElseThrow();
        assertThatThrownBy(reader::currentActiveAggregate).isInstanceOf(RedisAggregateUnavailableException.class);
        assertThat(coordination.markReady(lease)).isTrue();
        assertThat(reader.currentActiveAggregate().totals()).isEmpty();

        StringRedisTemplate observed = spy(redis);
        doAnswer(invocation -> {
            Object summaries = invocation.callRealMethod();
            var next = coordination.tryAcquire(Duration.ofSeconds(30)).orElseThrow();
            assertThat(coordination.markReady(next)).isTrue();
            return summaries;
        }).when(observed).executePipelined(ArgumentMatchers.<RedisCallback<Void>>any());
        var racingReader = new RedisAggregateReader(observed, fixed(end), () -> epochMinute(end));
        assertThatThrownBy(racingReader::currentActiveAggregate).isInstanceOf(RedisAggregateUnavailableException.class);
    }

    @Test
    void sumsExactMinorUnitsAcrossBucketsAndReturnsCanonicalCurrencyTotals() {
        Instant end = minute.plusSeconds(30);
        BigInteger large = new BigInteger("99999999999999999999999999999999999999");
        append("usd-full", minute.minusSeconds(61), "USD", large, minute.plusSeconds(42));
        append("usd-partial", end.minusNanos(1), "USD", BigInteger.TWO, end);
        append("jpy", minute.minusSeconds(60), "JPY", BigInteger.valueOf(100), end);
        append("kwd", minute, "KWD", BigInteger.valueOf(1230), end);
        append("eur", minute, "EUR", BigInteger.valueOf(1000), end);

        var result = readerAt(end).currentAggregate();

        assertThat(result.windowStart()).isEqualTo(end.minus(24, ChronoUnit.HOURS));
        assertThat(result.windowEnd()).isEqualTo(end);
        assertThat(result.lastUpdatedAt()).isEqualTo(minute.plusSeconds(42));
        assertThat(result.totals()).containsExactlyInAnyOrderEntriesOf(Map.of(
                "USD", "1000000000000000000000000000000000000.01", "JPY", "100", "KWD", "1.23", "EUR", "10"));
    }

    @Test
    void isolatesBothMinuteHashesAndEventMarkersAcrossGenerations() throws Exception {
        var rebuilding = new RedisAggregateNamespace("rebuild-01");
        var other = new RedisAggregateNamespace("rebuild-02");
        Instant end = minute.plusSeconds(30);
        Instant fullMinute = minute.minusSeconds(60);
        Instant ingestion = end.plusNanos(1);
        Instant partial = end.minusNanos(1);
        var reader = readerAt(end);

        append("shared-full", fullMinute, "USD", BigInteger.valueOf(100), end);
        append("shared-partial", partial, "EUR", BigInteger.valueOf(200), end);
        assertThat(reader.currentAggregate(rebuilding).totals()).isEmpty();

        var inserted = RedisMinuteBucketWriter.AppendResult.INSERTED;
        var duplicate = RedisMinuteBucketWriter.AppendResult.DUPLICATE;
        var conflict = RedisMinuteBucketWriter.AppendResult.CONFLICT;
        assertThat(writer.append(rebuilding, "shared-full", fullMinute, "USD", BigInteger.valueOf(300), ingestion))
                .isEqualTo(inserted);
        assertThat(writer.append(rebuilding, "shared-partial", partial, "EUR", BigInteger.valueOf(400), ingestion))
                .isEqualTo(inserted);
        assertThat(writer.append(rebuilding, "at-cutoff", end, "JPY", BigInteger.TEN, ingestion))
                .isEqualTo(inserted);
        assertThat(writer.append(rebuilding, "shared-full", fullMinute, "USD", BigInteger.valueOf(300), ingestion))
                .isEqualTo(duplicate);
        assertThat(writer.append(rebuilding, "shared-full", minute, "USD", BigInteger.valueOf(300), ingestion))
                .isEqualTo(conflict);
        assertThat(writer.append("shared-full", fullMinute, "USD", BigInteger.valueOf(100), ingestion))
                .isEqualTo(duplicate);
        assertThat(writer.append("shared-full", fullMinute, "USD", BigInteger.valueOf(300), ingestion))
                .isEqualTo(conflict);

        assertThat(reader.currentAggregate().totals()).containsExactlyInAnyOrderEntriesOf(Map.of("USD", "1", "EUR", "2"));
        assertThat(reader.currentAggregate().lastUpdatedAt()).isEqualTo(end);
        assertThat(reader.currentAggregate(RedisAggregateNamespace.LEGACY)).isEqualTo(reader.currentAggregate());
        assertThat(reader.currentAggregate(rebuilding).totals()).containsExactlyInAnyOrderEntriesOf(Map.of("USD", "3", "EUR", "4"));
        assertThat(reader.currentAggregate(rebuilding).lastUpdatedAt()).isEqualTo(ingestion);
        assertThat(reader.currentAggregate(other).totals()).isEmpty();
        assertThat(reader.currentAggregate(other).lastUpdatedAt()).isNull();

        // Assert literal keys and their absolute expiry rather than deriving expectations from production helpers.
        for (String prefix : List.of("transaction:aggregate:v1:", "transaction:aggregate:v1:generation:rebuild-01:")) {
            for (Instant eventMinute : List.of(fullMinute, minute)) {
                String summary = prefix + "minute:" + epochMinute(eventMinute);
                long bucketExpiry = eventMinute.plus(1441, ChronoUnit.MINUTES).toEpochMilli();
                assertExpiry(summary, bucketExpiry);
                assertExpiry(summary + ":prefix", bucketExpiry);
            }
            assertExpiry(prefix + "event:shared-full", fullMinute.plus(48, ChronoUnit.HOURS).toEpochMilli());
            assertExpiry(prefix + "event:shared-partial", partial.plus(48, ChronoUnit.HOURS).plusNanos(999_999).toEpochMilli());
        }
        assertThat(redis.hasKey("transaction:aggregate:v1:event:at-cutoff")).isFalse();
    }

    private static void assertExpiry(String key, long expectedExpiry) throws Exception {
        var result = REDIS.execInContainer("redis-cli", "--raw", "PEXPIRETIME", key);
        assertThat(result.getExitCode()).isZero();
        assertThat(result.getStdout().strip()).isEqualTo(Long.toString(expectedExpiry));
    }

    @Test
    void roundsDownOnlyTheLowerBoundaryAndBatchesExactlyTheFullMinuteReads() {
        Instant end = minute.plusSeconds(41);
        Instant firstMinute = minute.minus(24, ChronoUnit.HOURS);
        append("previous-minute", firstMinute.minusNanos(1), "EUR", BigInteger.ONE, firstMinute);
        append("rounded-in", firstMinute, "USD", BigInteger.ONE, firstMinute.plusNanos(1));
        append("at-start", end.minus(24, ChronoUnit.HOURS), "USD", BigInteger.TWO, end);

        StringRedisTemplate observed = spy(redis);
        doAnswer(invocation -> {
            List<?> responses = (List<?>) invocation.callRealMethod();
            assertThat(responses).hasSize(1440);
            assertThat((Map<?, ?>) responses.getFirst()).hasSize(1);
            return responses;
        }).when(observed).executePipelined(ArgumentMatchers.<RedisCallback<Void>>any());

        var result = new RedisAggregateReader(observed, fixed(end), () -> epochMinute(end)).currentAggregate();

        assertThat(result.totals()).containsExactlyEntriesOf(Map.of("USD", "0.03"));
        assertThat(result.lastUpdatedAt()).isEqualTo(end);
        verify(observed).executePipelined(ArgumentMatchers.<RedisCallback<Void>>any());
    }

    @Test
    void returnsEmptyForAnAlignedEndEvenWithAnEventAtTheCutoff() {
        append("at-end", minute, "USD", BigInteger.ONE, minute.plusNanos(1));
        StringRedisTemplate observed = spy(redis);

        var result = new RedisAggregateReader(observed, fixed(minute), () -> epochMinute(minute)).currentAggregate();

        assertThat(result.totals()).isEmpty();
        assertThat(result.lastUpdatedAt()).isNull();
        verify(observed, times(0)).execute(ArgumentMatchers.<RedisScript<List>>any(), anyList(), any(Object[].class));
    }

    @Test
    void keepsTheNanosecondCutoffDuringWritesAndFindsNewUpperMinuteCurrencies() throws Exception {
        Instant end = minute.plusSeconds(12).plusNanos(345678901);
        Instant includedIngestion = end.plusNanos(1);
        Instant excludedIngestion = end.plusNanos(2);
        append("existing", end.minusNanos(1), "USD", BigInteger.ONE, end);
        append("first-offset", minute, "USD", BigInteger.TWO, end);
        StringRedisTemplate observed = spy(redis);
        try (var executor = Executors.newSingleThreadExecutor()) {
            doAnswer(invocation -> {
                Object summaries = invocation.callRealMethod();
                executor.submit(() -> {
                    append("new-currency", end.minusNanos(1), "EUR", BigInteger.TWO, includedIngestion);
                    append("equal", end, "USD", BigInteger.TEN, excludedIngestion);
                    append("after", end.plusNanos(1), "USD", BigInteger.TEN, excludedIngestion);
                    append("excluded-currency", end, "JPY", BigInteger.TEN, excludedIngestion);
                }).get(10, TimeUnit.SECONDS);
                return summaries;
            }).when(observed).executePipelined(ArgumentMatchers.<RedisCallback<Void>>any());

            var result = new RedisAggregateReader(observed, fixed(end), () -> epochMinute(end)).currentAggregate();

            assertThat(result.totals()).containsExactlyInAnyOrderEntriesOf(Map.of("USD", "0.03", "EUR", "0.02"));
            assertThat(result.lastUpdatedAt()).isEqualTo(includedIngestion);
            verify(observed).execute(ArgumentMatchers.<RedisScript<List>>any(), anyList(), any(Object[].class));
        }
    }

    @Test
    void discardsAReadThatLosesItsOldestBucketAndRetriesWithFreshBounds() {
        Instant end = minute.plusSeconds(59).plusNanos(999_999_999);
        Instant newEnd = end.plusNanos(2);
        Instant oldest = minute.minus(24, ChronoUnit.HOURS);
        append("oldest", oldest, "JPY", BigInteger.TEN, oldest.plusNanos(1));
        append("old-end", end, "USD", BigInteger.ONE, newEnd);
        append("new-minute", newEnd.minusNanos(1), "EUR", BigInteger.TWO, newEnd);
        Clock clock = mock(Clock.class);
        when(clock.instant()).thenReturn(end, newEnd);
        AtomicInteger clockReads = new AtomicInteger();
        StringRedisTemplate observed = spy(redis);
        String oldestKey = RedisMinuteBucket.summaryKey(RedisAggregateNamespace.LEGACY, oldest);
        doAnswer(invocation -> {
            if (clockReads.get() == 1) {
                assertThat(redis.hasKey(oldestKey)).isTrue();
                assertThat(redis.expireAt(oldestKey, Date.from(Instant.EPOCH))).isTrue();
            }
            return invocation.callRealMethod();
        }).when(observed).executePipelined(ArgumentMatchers.<RedisCallback<Void>>any());
        var reader = new RedisAggregateReader(observed, clock, () -> {
            int read = clockReads.incrementAndGet();
            if (read == 2) {
                verify(observed).execute(ArgumentMatchers.<RedisScript<List>>any(), anyList(), any(Object[].class));
            }
            return epochMinute(read == 1 ? end : newEnd);
        });

        var result = reader.currentAggregate();

        assertThat(redis.hasKey(oldestKey)).isFalse();
        assertThat(result.windowEnd()).isEqualTo(newEnd);
        assertThat(result.windowStart()).isEqualTo(newEnd.minus(24, ChronoUnit.HOURS));
        assertThat(result.totals()).containsExactlyInAnyOrderEntriesOf(Map.of("USD", "0.01", "EUR", "0.02"));
        assertThat(result.lastUpdatedAt()).isEqualTo(newEnd);
        assertThat(clockReads.get()).isEqualTo(4);
        verify(clock, times(2)).instant();
        verify(observed, times(2)).executePipelined(ArgumentMatchers.<RedisCallback<Void>>any());
    }

    @Test
    void signalsUnavailableAfterThreeRolloverCrossings() {
        Instant end = minute.plusSeconds(59);
        Clock clock = mock(Clock.class);
        when(clock.instant()).thenReturn(end, end.plusSeconds(60), end.plusSeconds(120));
        AtomicInteger clockReads = new AtomicInteger();
        var reader = new RedisAggregateReader(redis, clock,
                () -> epochMinute(end) + (clockReads.incrementAndGet() / 2));

        assertThatThrownBy(reader::currentAggregate)
                .isInstanceOf(RedisAggregateUnavailableException.class)
                .hasMessageContaining("three attempts");
        assertThat(clockReads.get()).isEqualTo(6);
        verify(clock, times(3)).instant();
    }

    @Test
    void checksRealRedisTimeBeforeReadingEvenWhenTheApplicationClockIsStale() {
        Instant stale = minute.minus(5, ChronoUnit.MINUTES);
        StringRedisTemplate observed = spy(redis);
        var reader = new RedisAggregateReader(observed, fixed(stale));

        assertThatThrownBy(reader::currentAggregate).isInstanceOf(RedisAggregateUnavailableException.class);
        verify(observed, times(3)).execute(ArgumentMatchers.<RedisCallback<Long>>any());
        verify(observed, times(0)).executePipelined(ArgumentMatchers.<RedisCallback<Void>>any());
    }

    @Test
    void readsAnEmptyResultWithTheRealRedisClock() {
        var result = new RedisAggregateReader(redis, Clock.systemUTC()).currentAggregate();

        assertThat(result.totals()).isEmpty();
        assertThat(result.lastUpdatedAt()).isNull();
    }

    @Test
    void signalsUnavailableIfRedisHasStopped() {
        RedisStandaloneConfiguration config;
        try (GenericContainer<?> stopped = redisContainer()) {
            stopped.start();
            config = new RedisStandaloneConfiguration(stopped.getHost(), stopped.getMappedPort(6379));
        }
        var connection = new LettuceConnectionFactory(config);
        try {
            connection.afterPropertiesSet();
            var reader = new RedisAggregateReader(new StringRedisTemplate(connection), Clock.systemUTC());

            assertThatThrownBy(reader::currentAggregate)
                    .isInstanceOf(RedisAggregateUnavailableException.class)
                    .hasCauseInstanceOf(DataAccessException.class);
        } finally {
            connection.destroy();
        }
    }

    private static GenericContainer<?> redisContainer() {
        return new GenericContainer<>("redis:8-alpine").withExposedPorts(6379)
                .withCommand("redis-server", "--maxmemory-policy", "noeviction");
    }

    private static RedisStandaloneConfiguration redisConfiguration() {
        return new RedisStandaloneConfiguration(REDIS.getHost(), REDIS.getMappedPort(6379));
    }

    private static void append(String id, Instant timestamp, String currency, BigInteger minorUnits, Instant ingestedAt) {
        assertThat(writer.append(id, timestamp, currency, minorUnits, ingestedAt)).isEqualTo(RedisMinuteBucketWriter.AppendResult.INSERTED);
    }

    private static RedisAggregateReader readerAt(Instant end) {
        return new RedisAggregateReader(redis, fixed(end), () -> epochMinute(end));
    }

    private static Clock fixed(Instant time) {
        return Clock.fixed(time, ZoneOffset.UTC);
    }

    private static long epochMinute(Instant time) {
        return time.getEpochSecond() / 60;
    }
}
