package com.example.transactionaggregation.ingestion;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;

import com.example.transactionaggregation.application.CompletedTransactionMapper;
import com.example.transactionaggregation.domain.CompletedTransaction;
import com.example.transactionaggregation.persistence.TransactionEventRepository;
import org.springframework.stereotype.Service;

@Service
public class DefaultCompletedTransactionHandler implements CompletedTransactionHandler {
    private static final Duration WINDOW = Duration.ofHours(24);

    private final CompletedTransactionMapper mapper;
    private final TransactionEventRepository repository;
    private final Clock clock;

    public DefaultCompletedTransactionHandler(CompletedTransactionMapper mapper, TransactionEventRepository repository, Clock clock) {
        this.mapper = mapper;
        this.repository = repository;
        this.clock = clock;
    }

    @Override
    public void handle(CompletedTransactionEvent event) {
        Instant now = clock.instant();
        CompletedTransaction transaction = mapper.toDomain(event);
        if (!isEligible(transaction.eventTimestamp(), now)) {
            return;
        }
        var result = repository.insertIfAbsent(transaction, now);
        if (result == TransactionEventRepository.InsertResult.CONFLICT) {
            throw new ConflictingTransactionException(transaction.eventId());
        }
    }

    private static boolean isEligible(Instant timestamp, Instant now) {
        return !timestamp.isBefore(now.minus(WINDOW)) && timestamp.isBefore(now);
    }
}
