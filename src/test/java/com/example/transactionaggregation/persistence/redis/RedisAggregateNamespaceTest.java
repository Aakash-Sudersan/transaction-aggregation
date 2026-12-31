package com.example.transactionaggregation.persistence.redis;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

import java.math.BigInteger;
import java.time.Clock;
import java.time.Instant;

import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;

class RedisAggregateNamespaceTest {
    @Test
    void validatesGenerationIdentifiers() {
        for (String invalid : new String[] {null, "", " ", "a:b", "a/b", "a{b}", "a*b", "a?b", "a\nb", "é", "a".repeat(65)}) {
            assertThatThrownBy(() -> new RedisAggregateNamespace(invalid)).isInstanceOf(IllegalArgumentException.class);
        }
        assertThat(new RedisAggregateNamespace("A_1-b").generation()).isEqualTo("A_1-b");
        assertThat(new RedisAggregateNamespace("a".repeat(64)).generation()).hasSize(64);
        assertThat(new RedisAggregateNamespace("v1")).isEqualTo(RedisAggregateNamespace.LEGACY);
    }

    @Test
    void rejectsMissingNamespaceBeforeAccessingRedis() {
        var redis = mock(StringRedisTemplate.class);
        var writer = new RedisMinuteBucketWriter(redis);
        var reader = new RedisAggregateReader(redis, Clock.systemUTC());
        Instant now = Instant.now();
        assertThatThrownBy(() -> writer.append(null, "id", now, "USD", BigInteger.ONE, now))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> reader.currentAggregate(null)).isInstanceOf(NullPointerException.class);
        verifyNoInteractions(redis);
    }
}
