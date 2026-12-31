package com.example.transactionaggregation.persistence.redis;

import org.springframework.dao.DataAccessResourceFailureException;

/** A Redis write has no confirmed result and the source record must remain retryable. */
public final class RedisWriteFailedException extends DataAccessResourceFailureException {
    public RedisWriteFailedException(String message) {
        super(message);
    }

    public RedisWriteFailedException(String message, Throwable cause) {
        super(message, cause);
    }
}
