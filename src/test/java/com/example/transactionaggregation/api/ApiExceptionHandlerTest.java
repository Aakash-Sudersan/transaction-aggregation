package com.example.transactionaggregation.api;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.example.transactionaggregation.persistence.redis.RedisAggregateUnavailableException;
import org.junit.jupiter.api.Test;

class ApiExceptionHandlerTest {
    @Test
    void returnsMachineReadableRedisUnavailableError() {
        ApiExceptionHandler handler = new ApiExceptionHandler();

        ApiExceptionHandler.ApiError response = handler.redisUnavailable(
                new RedisAggregateUnavailableException("redis is unavailable"));

        assertEquals("redis_unavailable", response.code());
        assertEquals("Aggregate data is temporarily unavailable", response.message());
    }
}
