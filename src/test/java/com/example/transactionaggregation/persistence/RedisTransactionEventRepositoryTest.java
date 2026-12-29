package com.example.transactionaggregation.persistence;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.ListOperations;
import org.springframework.data.redis.core.SetOperations;
import org.springframework.data.redis.core.StringRedisTemplate;

class RedisTransactionEventRepositoryTest {
    @Test
    void includesTheFullMinuteContainingTheExactWindowStart() {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        ListOperations<String, String> lists = mock(ListOperations.class);
        SetOperations<String, String> sets = mock(SetOperations.class);
        when(redis.opsForList()).thenReturn(lists);
        when(redis.opsForSet()).thenReturn(sets);
        when(sets.members("transaction:namespace:active:currencies")).thenReturn(Set.of("USD"));

        long startMinute = Instant.parse("2026-12-23T12:00:00Z").getEpochSecond() / 60;
        long ingestedAt = Instant.parse("2026-12-23T12:00:35Z").toEpochMilli();
        when(lists.range("transaction:namespace:active:minute:" + startMinute + ":USD", 0, -1L))
                .thenReturn(List.of("1234|" + ingestedAt + "|" + Instant.parse("2026-12-23T12:00:05Z").getEpochSecond() + "|0"));
        when(lists.range("transaction:namespace:active:minute:" + (startMinute + 1) + ":USD", 0, -1L))
                .thenReturn(List.of());

        var result = new RedisTransactionEventRepository(redis, "active").aggregateSince(
                Instant.parse("2026-12-23T12:00:30Z"), Instant.parse("2026-12-23T12:01:10Z"));

        assertEquals("1234", result.totals().get("USD").toString());
        assertEquals(Instant.ofEpochMilli(ingestedAt), result.lastUpdatedAt());
    }

    @Test
    void excludesEventsAtOrAfterTheExclusiveWindowEnd() {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        ListOperations<String, String> lists = mock(ListOperations.class);
        SetOperations<String, String> sets = mock(SetOperations.class);
        when(redis.opsForList()).thenReturn(lists);
        when(redis.opsForSet()).thenReturn(sets);
        when(sets.members("transaction:namespace:active:currencies")).thenReturn(Set.of("USD"));

        long endMinute = Instant.parse("2026-12-23T12:01:00Z").getEpochSecond() / 60;
        long ingestedAt = Instant.parse("2026-12-23T12:01:10Z").toEpochMilli();
        when(lists.range("transaction:namespace:active:minute:" + (endMinute - 1) + ":USD", 0, -1L)).thenReturn(List.of());
        when(lists.range("transaction:namespace:active:minute:" + endMinute + ":USD", 0, -1L)).thenReturn(List.of(
                entry("250", ingestedAt, "2026-12-23T12:01:09.999999999Z"),
                entry("300", ingestedAt, "2026-12-23T12:01:10Z"),
                entry("450", ingestedAt, "2026-12-23T12:01:10.000000001Z")));

        var result = new RedisTransactionEventRepository(redis, "active").aggregateSince(
                Instant.parse("2026-12-23T12:00:10Z"), Instant.parse("2026-12-23T12:01:10Z"));

        assertEquals("250", result.totals().get("USD").toString());
        assertEquals(Instant.ofEpochMilli(ingestedAt), result.lastUpdatedAt());
    }

    private static String entry(String minorUnits, long ingestedAt, String eventTimestamp) {
        Instant timestamp = Instant.parse(eventTimestamp);
        return minorUnits + "|" + ingestedAt + "|" + timestamp.getEpochSecond() + "|" + timestamp.getNano();
    }
}
