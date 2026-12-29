package com.example.transactionaggregation.api;

import java.time.Instant;

import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice
public class ApiExceptionHandler {
    @ExceptionHandler(DataAccessException.class)
    @ResponseStatus(HttpStatus.SERVICE_UNAVAILABLE)
    public ApiError databaseUnavailable(DataAccessException exception) {
        return new ApiError("database_unavailable", "Aggregate data is temporarily unavailable", Instant.now());
    }

    public record ApiError(String code, String message, Instant timestamp) {}
}
