package com.example.transactionaggregation.persistence.redis;

import static com.example.transactionaggregation.persistence.redis.RedisMinuteBucketWriter.AppendResult.CONFLICT;
import static com.example.transactionaggregation.persistence.redis.RedisMinuteBucketWriter.AppendResult.DUPLICATE;
import static com.example.transactionaggregation.persistence.redis.RedisMinuteBucketWriter.AppendResult.INSERTED;
import static com.example.transactionaggregation.persistence.redis.RedisMinuteBucketWriter.AppendResult.SKIPPED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigInteger;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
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
class RedisMinuteBucketWriterTest {
    @Container
    private static final GenericContainer<?> REDIS = new GenericContainer<>("redis:8-alpine")
            .withExposedPorts(6379)
            .withCommand("redis-server", "--maxmemory-policy", "noeviction");

    private static LettuceConnectionFactory connectionFactory;
    private static StringRedisTemplate redis;
    private static RedisMinuteBucketWriter writer;

    @BeforeAll
    static void connect() {
        connectionFactory = new LettuceConnectionFactory(
                new RedisStandaloneConfiguration(REDIS.getHost(), REDIS.getMappedPort(6379)));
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

    @Test
    void storesExactTotalsPerUtcMinuteAndCurrencyWithLatestIngestionTime() {
        Instant minute = recentMinute(10);
        Instant latest = minute.plusSeconds(130).plusNanos(123456789);
        Instant earlier = latest.minusNanos(1);
        BigInteger large = new BigInteger("99999999999999999999999999999999999999");

        assertThat(writer.append("usd-1", minute, "USD", large, latest)).isEqualTo(INSERTED);
        assertThat(writer.append("usd-2", minute.plusSeconds(59).plusNanos(999999999), "USD",
                BigInteger.ONE, earlier)).isEqualTo(INSERTED);
        assertThat(writer.append("eur-1", minute, "EUR", BigInteger.TWO, earlier)).isEqualTo(INSERTED);
        assertThat(writer.append("usd-next", minute.plusSeconds(60), "USD", BigInteger.TEN, earlier)).isEqualTo(INSERTED);

        Map<Object, Object> amounts = redis.opsForHash().entries(bucket(minute));
        assertThat(amounts).containsOnlyKeys("USD", "EUR");
        assertAggregate((String) amounts.get("USD"), large.add(BigInteger.ONE), latest);
        assertAggregate((String) amounts.get("EUR"), BigInteger.TWO, earlier);
        assertAggregate((String) redis.opsForHash().get(bucket(minute.plusSeconds(60)), "USD"),
                BigInteger.TEN, earlier);
    }

    @Test
    void ignoresIneligibleEventsAndKeepsExpiryFixedForLateArrivals() throws Exception {
        Instant minute = recentMinute(20);
        Instant eventTime = minute.plusSeconds(5).plusNanos(1);
        Instant windowEnd = eventTime.plus(24, ChronoUnit.HOURS);
        Instant expiry = minute.plus(1441, ChronoUnit.MINUTES);

        assertThat(writer.append("too-old", eventTime.minusNanos(1), "JPY", BigInteger.ONE, windowEnd)).isEqualTo(SKIPPED);
        assertThat(writer.append("at-end", windowEnd, "USD", BigInteger.ONE, windowEnd)).isEqualTo(SKIPPED);
        assertThat(writer.append("future", windowEnd.plusNanos(1), "USD", BigInteger.ONE, windowEnd)).isEqualTo(SKIPPED);
        assertThat(redis.hasKey(bucket(minute))).isFalse();
        assertThat(redis.hasKey(bucket(windowEnd))).isFalse();

        assertThat(writer.append("first", eventTime, "JPY", BigInteger.ONE, eventTime.plusSeconds(1))).isEqualTo(INSERTED);
        assertThat(writer.append("late", eventTime, "JPY", BigInteger.ONE, windowEnd)).isEqualTo(INSERTED);
        assertAggregate((String) redis.opsForHash().get(bucket(minute), "JPY"), BigInteger.TWO, windowEnd);
        for (String key : List.of(bucket(minute), bucket(minute) + ":prefix")) {
            assertThat(redisCommand("PEXPIRETIME", key)).isEqualTo(Long.toString(expiry.toEpochMilli()));
        }
        long expectedMarkerExpiry = eventTime.plus(48, ChronoUnit.HOURS).toEpochMilli() + 1;
        assertThat(redisCommand("PEXPIRETIME", marker("first"))).isEqualTo(Long.toString(expectedMarkerExpiry));
        assertThat(redisCommand("PEXPIRETIME", marker("late"))).isEqualTo(Long.toString(expectedMarkerExpiry));
        assertThat(writer.append("first", eventTime, "JPY", BigInteger.ONE, windowEnd)).isEqualTo(DUPLICATE);
        assertThat(redisCommand("PEXPIRETIME", marker("first"))).isEqualTo(Long.toString(expectedMarkerExpiry));

        Instant expired = recentMinute(1500);
        assertThat(writer.append("expired-replay", expired, "USD", BigInteger.ONE, expired.plusSeconds(1)))
                .isEqualTo(SKIPPED);
        assertThat(redis.hasKey(bucket(expired))).isFalse();
        assertThat(redis.hasKey(bucket(expired) + ":prefix")).isFalse();
        assertThat(redis.hasKey(marker("expired-replay"))).isFalse();
    }

    @Test
    void deniedMarkerWriteLeavesBothHashesAndTheirExpiryUnchangedUntilPermissionIsRestored() throws Exception {
        Instant minute = recentMinute(45);
        Instant ingestedAt = minute.plusSeconds(10);
        String summary = bucket(minute);
        String prefix = summary + ":prefix";
        String eventId = "denied-marker";
        assertThat(writer.append("acl-seed", minute, "USD", BigInteger.ONE, ingestedAt)).isEqualTo(INSERTED);
        var originalSummary = redis.opsForHash().entries(summary);
        var originalPrefixes = redis.opsForHash().entries(prefix);
        String originalSummaryExpiry = redisCommand("PEXPIRETIME", summary);
        String originalPrefixExpiry = redisCommand("PEXPIRETIME", prefix);

        String username = "marker-writer";
        assertThat(redisCommand("ACL", "SETUSER", username, "on", ">test-password", "~*", "+@all", "-set"))
                .isEqualTo("OK");
        var configuration = new RedisStandaloneConfiguration(REDIS.getHost(), REDIS.getMappedPort(6379));
        configuration.setUsername(username);
        configuration.setPassword(RedisPassword.of("test-password"));
        var restrictedConnection = new LettuceConnectionFactory(configuration);
        try {
            restrictedConnection.afterPropertiesSet();
            var restrictedWriter = new RedisMinuteBucketWriter(new StringRedisTemplate(restrictedConnection));
            for (int attempt = 0; attempt < 2; attempt++) {
                assertThatThrownBy(() -> restrictedWriter.append(eventId, minute, "USD", BigInteger.TWO, ingestedAt))
                        .isInstanceOf(DataAccessException.class)
                        .hasStackTraceContaining("NOPERM Aggregate write denied for SET");
                assertThat(redis.opsForHash().entries(summary)).isEqualTo(originalSummary);
                assertThat(redis.opsForHash().entries(prefix)).isEqualTo(originalPrefixes);
                assertThat(redisCommand("PEXPIRETIME", summary)).isEqualTo(originalSummaryExpiry);
                assertThat(redisCommand("PEXPIRETIME", prefix)).isEqualTo(originalPrefixExpiry);
                assertThat(redis.hasKey(marker(eventId))).isFalse();
            }

            assertThat(redisCommand("ACL", "SETUSER", username, "+set")).isEqualTo("OK");
            assertThat(restrictedWriter.append(eventId, minute, "USD", BigInteger.TWO, ingestedAt)).isEqualTo(INSERTED);
            assertThat(restrictedWriter.append(eventId, minute, "USD", BigInteger.TWO, ingestedAt)).isEqualTo(DUPLICATE);
            assertThat(redis.hasKey(marker(eventId))).isTrue();
            assertAggregate((String) redis.opsForHash().get(summary, "USD"), BigInteger.valueOf(3), ingestedAt);
            assertAggregate((String) redis.opsForHash().get(prefix, "USD:00000000000"),
                    BigInteger.valueOf(3), ingestedAt);
        } finally {
            restrictedConnection.destroy();
            redisCommand("ACL", "DELUSER", username);
        }
    }

    @Test
    void wrongPrefixKeyTypeLeavesSummaryAndMarkerUntouched() {
        Instant minute = recentMinute(55);
        String summary = bucket(minute);
        String prefix = summary + ":prefix";
        String eventId = "wrong-prefix-type";
        redis.opsForValue().set(prefix, "not a hash");
        try {
            assertThatThrownBy(() -> writer.append(eventId, minute, "USD", BigInteger.ONE, minute.plusSeconds(1)))
                    .isInstanceOf(DataAccessException.class)
                    .hasStackTraceContaining("WRONGTYPE");
            assertThat(redis.hasKey(summary)).isFalse();
            assertThat(redis.opsForValue().get(prefix)).isEqualTo("not a hash");
            assertThat(redis.hasKey(marker(eventId))).isFalse();
        } finally {
            redis.delete(prefix);
        }
    }

    @Test
    void rejectsConflictingReuseAfterOriginalBucketExpires() throws Exception {
        Instant original = recentMinute(1439);
        Instant now = Instant.now();
        String eventId = "outlives-original-bucket";
        assertThat(writer.append(eventId, original, "USD", BigInteger.ONE, now)).isEqualTo(INSERTED);
        String originalMarker = redis.opsForValue().get(marker(eventId));
        String originalExpiry = redisCommand("PEXPIRETIME", marker(eventId));

        // Expire the original hashes without advancing Redis's clock or the marker.
        redis.expireAt(bucket(original), now.minusSeconds(1));
        redis.expireAt(bucket(original) + ":prefix", now.minusSeconds(1));
        assertThat(redis.hasKey(bucket(original))).isFalse();
        assertThat(redis.hasKey(bucket(original) + ":prefix")).isFalse();

        Instant changed = recentMinute(65);
        assertThat(writer.append(eventId, changed, "USD", BigInteger.ONE, now)).isEqualTo(CONFLICT);
        assertThat(redis.hasKey(bucket(changed))).isFalse();
        assertThat(redis.hasKey(bucket(changed) + ":prefix")).isFalse();
        assertThat(redis.opsForValue().get(marker(eventId))).isEqualTo(originalMarker);
        assertThat(redisCommand("PEXPIRETIME", marker(eventId))).isEqualTo(originalExpiry);
    }

    @Test
    void anEventIdIsAtomicAcrossConcurrentDeliveriesAndDifferentBuckets() throws Exception {
        Instant minute = recentMinute(40);
        Instant ingestedAt = minute.plusSeconds(61);
        String eventId = "concurrent-redelivery";
        Callable<RedisMinuteBucketWriter.AppendResult> delivery =
                () -> writer.append(eventId, minute, "USD", BigInteger.ONE, ingestedAt);

        try (var executor = Executors.newFixedThreadPool(8)) {
            var results = executor.invokeAll(Collections.nCopies(16, delivery), 20, TimeUnit.SECONDS);
            var outcomes = new ArrayList<RedisMinuteBucketWriter.AppendResult>();
            for (var result : results) {
                outcomes.add(result.get());
            }
            assertThat(outcomes).containsOnly(INSERTED, DUPLICATE);
            assertThat(outcomes).containsOnlyOnce(INSERTED);
        }

        assertThat(writer.append(eventId, minute, "USD", BigInteger.ONE, ingestedAt.plusSeconds(1)))
                .isEqualTo(DUPLICATE);
        assertThat(writer.append(eventId, minute.plusSeconds(60), "USD", BigInteger.ONE, ingestedAt))
                .isEqualTo(CONFLICT);
        assertThat(writer.append(eventId, minute, "EUR", BigInteger.ONE, ingestedAt))
                .isEqualTo(CONFLICT);
        assertAggregate((String) redis.opsForHash().get(bucket(minute), "USD"), BigInteger.ONE, ingestedAt);
        assertThat(redis.opsForHash().entries(bucket(minute))).containsOnlyKeys("USD");
        assertThat(redis.hasKey(bucket(minute.plusSeconds(60)))).isFalse();
    }

    @Test
    void concurrentWritesPreserveExactTotalsAndAnExclusiveNanosecondCutoff() throws Exception {
        Instant minute = recentMinute(30);
        // Choose the cutoff before writes finish. Events equal to or beyond it have later ingestion times.
        Instant cutoff = minute.plusSeconds(12).plusNanos(345678901);
        Instant includedIngestion = cutoff.plusSeconds(1);
        Instant excludedIngestion = cutoff.plusSeconds(2);
        BigInteger amount = new BigInteger("9223372036854775808");
        List<Callable<RedisMinuteBucketWriter.AppendResult>> writes = new ArrayList<>();
        for (int i = 0; i < 32; i++) {
            int eventNumber = i;
            writes.add(() -> writer.append("included-" + eventNumber, cutoff.minusNanos(1), "USD",
                    amount, includedIngestion));
            writes.add(() -> writer.append("equal-" + eventNumber, cutoff, "USD", BigInteger.ONE,
                    excludedIngestion));
            writes.add(() -> writer.append("after-" + eventNumber, cutoff.plusNanos(1), "USD", BigInteger.ONE,
                    excludedIngestion));
        }
        writes.add(() -> writer.append("earlier", minute, "USD", BigInteger.ONE, includedIngestion.minusNanos(1)));
        try (var executor = Executors.newFixedThreadPool(8)) {
            for (var result : executor.invokeAll(writes, 20, TimeUnit.SECONDS)) {
                assertThat(result.get()).isEqualTo(INSERTED);
            }
        }

        BigInteger included = amount.multiply(BigInteger.valueOf(32)).add(BigInteger.ONE);
        assertAggregate((String) redis.opsForHash().get(bucket(minute), "USD"),
                included.add(BigInteger.valueOf(64)), excludedIngestion);
        List<String> values = redis.<String, String>opsForHash().multiGet(bucket(minute) + ":prefix",
                prefixesBefore("USD", "12345678901"));
        BigInteger total = BigInteger.ZERO;
        String latest = "";
        for (String value : values) {
            if (value != null) {
                String[] parts = value.split("\\|");
                total = total.add(new BigInteger(parts[0]));
                if (parts[1].compareTo(latest) > 0) {
                    latest = parts[1];
                }
            }
        }
        assertThat(total).isEqualTo(included);
        assertThat(decodeTimestamp(latest)).isEqualTo(includedIngestion);
    }

    private static String redisCommand(String... arguments) throws Exception {
        var command = new ArrayList<>(List.of("redis-cli", "--raw"));
        command.addAll(List.of(arguments));
        var result = REDIS.execInContainer(command.toArray(String[]::new));
        assertThat(result.getExitCode()).isZero();
        return result.getStdout().strip();
    }

    private static List<String> prefixesBefore(String currency, String offset) {
        List<String> fields = new ArrayList<>();
        for (int i = 0; i < offset.length(); i++) {
            for (char digit = '0'; digit < offset.charAt(i); digit++) {
                fields.add(currency + ":" + offset.substring(0, i) + digit);
            }
        }
        return fields;
    }

    private static void assertAggregate(String value, BigInteger expectedTotal, Instant expectedIngestedAt) {
        assertThat(value).isNotNull();
        String[] parts = value.split("\\|");
        assertThat(parts[0]).isEqualTo(expectedTotal.toString());
        assertThat(decodeTimestamp(parts[1])).isEqualTo(expectedIngestedAt);
    }

    private static Instant decodeTimestamp(String timestamp) {
        long seconds = Long.parseLong(timestamp.substring(0, 17)) + Instant.MIN.getEpochSecond();
        return Instant.ofEpochSecond(seconds, Long.parseLong(timestamp.substring(17)));
    }

    private static Instant recentMinute(long minutesAgo) {
        return Instant.now().truncatedTo(ChronoUnit.MINUTES).minus(minutesAgo, ChronoUnit.MINUTES);
    }

    private static String marker(String eventId) {
        return "transaction:aggregate:v1:event:" + eventId;
    }

    private static String bucket(Instant timestamp) {
        return "transaction:aggregate:v1:minute:" + timestamp.truncatedTo(ChronoUnit.MINUTES).getEpochSecond() / 60;
    }
}
