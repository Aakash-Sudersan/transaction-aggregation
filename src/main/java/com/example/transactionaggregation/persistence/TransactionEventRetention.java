package com.example.transactionaggregation.persistence;

import java.time.Clock;
import java.time.Duration;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class TransactionEventRetention {
    private static final Duration RETENTION = Duration.ofHours(48);

    private final TransactionEventRepository repository;
    private final Clock clock;

    public TransactionEventRetention(TransactionEventRepository repository, Clock clock) {
        this.repository = repository;
        this.clock = clock;
    }

    @Scheduled(fixedDelayString = "${app.retention.cleanup-interval-ms:3600000}")
    public void removeExpiredEvents() {
        repository.deleteBefore(clock.instant().minus(RETENTION));
    }
}
