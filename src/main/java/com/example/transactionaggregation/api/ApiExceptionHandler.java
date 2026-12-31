package com.example.transactionaggregation.api;

import java.time.Instant;

import com.example.transactionaggregation.persistence.redis.RedisAggregateUnavailableException;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice
public class ApiExceptionHandler {
    @ExceptionHandler(RedisAggregateUnavailableException.class)
    @ResponseStatus(HttpStatus.SERVICE_UNAVAILABLE)
    public ApiError redisUnavailable(RedisAggregateUnavailableException exception) {
        return new ApiError("redis_unavailable", "Aggregate data is temporarily unavailable", Instant.now());
    }

    public record ApiError(String code, String message, Instant timestamp) {}
}
