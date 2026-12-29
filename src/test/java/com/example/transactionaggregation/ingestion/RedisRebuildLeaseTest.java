package com.example.transactionaggregation.ingestion;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Duration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.data.redis.core.script.RedisScript;

class RedisRebuildLeaseTest {
    private StringRedisTemplate redis;
    private ValueOperations<String, String> values;
    private RedisRebuildLease lease;

    @SuppressWarnings("unchecked")
    @BeforeEach
    void setUp() {
        redis = mock(StringRedisTemplate.class);
        values = mock(ValueOperations.class);
        when(redis.opsForValue()).thenReturn(values);
        lease = new RedisRebuildLease(redis);
    }

    @Test
    void competingRebuildCannotAcquireExistingRedisLease() {
        when(values.setIfAbsent(eq(RedisRebuildLease.LOCK_KEY), eq("candidate-b"), any(Duration.class)))
                .thenReturn(false);

        assertFalse(lease.acquire("candidate-b"));
        verify(values).setIfAbsent(eq(RedisRebuildLease.LOCK_KEY), eq("candidate-b"), any(Duration.class));
    }

    @Test
    void lostOwnershipPreventsRenewalAndConditionalPromotion() {
        when(redis.execute(any(RedisScript.class), any(), any(Object[].class))).thenReturn(0L);

        assertFalse(lease.renew("stale-candidate"));
        assertFalse(lease.promote("stale-candidate"));
        verify(redis, org.mockito.Mockito.times(2)).execute(any(RedisScript.class), any(), any(Object[].class));
    }

    @Test
    void currentOwnerCanRenewAndPromoteAtomically() {
        when(redis.execute(any(RedisScript.class), any(), any(Object[].class))).thenReturn(1L);

        assertTrue(lease.renew("owner"));
        assertTrue(lease.promote("owner"));
    }
}
