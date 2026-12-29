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
        when(sets.members("transaction:currencies")).thenReturn(Set.of("USD"));

        long startMinute = Instant.parse("2026-12-23T12:00:00Z").getEpochSecond() / 60;
        long ingestedAt = Instant.parse("2026-12-23T12:00:35Z").toEpochMilli();
        when(lists.range("transaction:minute:" + startMinute + ":USD", 0, -1L))
                .thenReturn(List.of("1234|" + ingestedAt));
        when(lists.range("transaction:minute:" + (startMinute + 1) + ":USD", 0, -1L))
                .thenReturn(List.of());

        var result = new RedisTransactionEventRepository(redis).aggregateSince(
                Instant.parse("2026-12-23T12:00:30Z"), Instant.parse("2026-12-23T12:01:10Z"));

        assertEquals("1234", result.totals().get("USD").toString());
        assertEquals(Instant.ofEpochMilli(ingestedAt), result.lastUpdatedAt());
    }
}
