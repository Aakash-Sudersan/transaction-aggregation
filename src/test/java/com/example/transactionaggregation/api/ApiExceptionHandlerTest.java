package com.example.transactionaggregation.api;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;

class ApiExceptionHandlerTest {
    @Test
    void returnsMachineReadableDatabaseUnavailableError() {
        ApiExceptionHandler handler = new ApiExceptionHandler();

        ApiExceptionHandler.ApiError response = handler.databaseUnavailable(
                new DataAccessResourceFailureException("database is unavailable"));

        assertEquals("database_unavailable", response.code());
        assertEquals("Aggregate data is temporarily unavailable", response.message());
    }
}
