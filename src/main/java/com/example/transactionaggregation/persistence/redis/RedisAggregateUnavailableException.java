package com.example.transactionaggregation.persistence.redis;

import org.springframework.dao.DataAccessResourceFailureException;

/** The Redis aggregate could not be served and should be mapped to HTTP 503 at cutover. */
public final class RedisAggregateUnavailableException extends DataAccessResourceFailureException {
    public RedisAggregateUnavailableException(String message) {
        super(message);
    }

    public RedisAggregateUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
