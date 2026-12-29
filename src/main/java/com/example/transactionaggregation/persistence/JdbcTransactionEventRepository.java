package com.example.transactionaggregation.persistence;

import java.math.BigDecimal;
import java.sql.PreparedStatement;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.Map;

import com.example.transactionaggregation.domain.CompletedTransaction;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.PreparedStatementCreator;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class JdbcTransactionEventRepository implements TransactionEventRepository {

    private static final String INSERT_IF_ABSENT = """
            INSERT INTO transaction_event (event_id, event_timestamp, currency_code, amount, ingested_at)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT (event_id) DO NOTHING
            """;

    private static final String FIND_BY_EVENT_ID = """
            SELECT event_timestamp, currency_code, amount
            FROM transaction_event
            WHERE event_id = ?
            """;

    private static final String AGGREGATE = """
            SELECT currency_code, SUM(amount) AS total, MAX(ingested_at) AS last_updated_at
            FROM transaction_event
            WHERE event_timestamp >= ? AND event_timestamp < ?
            GROUP BY currency_code
            ORDER BY currency_code
            """;

    private static final String DELETE_BEFORE = "DELETE FROM transaction_event WHERE event_timestamp < ?";

    private static final RowMapper<StoredTransaction> STORED_TRANSACTION_ROW_MAPPER = (resultSet, rowNumber) ->
            new StoredTransaction(
                    resultSet.getObject("event_timestamp", OffsetDateTime.class).toInstant(),
                    resultSet.getString("currency_code"),
                    resultSet.getBigDecimal("amount"));

    private final JdbcTemplate jdbcTemplate;

    public JdbcTransactionEventRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Override
    @Transactional
    public InsertResult insertIfAbsent(CompletedTransaction transaction, Instant ingestedAt) {
        int insertedRows = jdbcTemplate.update(insertStatement(transaction, ingestedAt));
        if (insertedRows == 1) {
            return InsertResult.INSERTED;
        }

        StoredTransaction stored = jdbcTemplate.queryForObject(
                FIND_BY_EVENT_ID,
                STORED_TRANSACTION_ROW_MAPPER,
                transaction.eventId());
        if (hasSameTransactionContent(stored, transaction)) {
            return InsertResult.DUPLICATE;
        }
        return InsertResult.CONFLICT;
    }

    @Override
    public AggregateTotals aggregateSince(Instant windowStart, Instant windowEnd) {
        Map<String, BigDecimal> totals = new LinkedHashMap<>();
        Instant[] lastUpdated = {null};
        jdbcTemplate.query(AGGREGATE, resultSet -> {
            totals.put(resultSet.getString("currency_code"), resultSet.getBigDecimal("total"));
            Instant ingestedAt = resultSet.getObject("last_updated_at", OffsetDateTime.class).toInstant();
            if (lastUpdated[0] == null || ingestedAt.isAfter(lastUpdated[0])) {
                lastUpdated[0] = ingestedAt;
            }
        }, OffsetDateTime.ofInstant(windowStart, ZoneOffset.UTC), OffsetDateTime.ofInstant(windowEnd, ZoneOffset.UTC));
        return new AggregateTotals(totals, lastUpdated[0]);
    }

    @Override
    public int deleteBefore(Instant cutoff) {
        return jdbcTemplate.update(DELETE_BEFORE, OffsetDateTime.ofInstant(cutoff, ZoneOffset.UTC));
    }

    private static PreparedStatementCreator insertStatement(
            CompletedTransaction transaction,
            Instant ingestedAt) {
        return connection -> {
            PreparedStatement statement = connection.prepareStatement(INSERT_IF_ABSENT);
            statement.setString(1, transaction.eventId());
            statement.setObject(2, OffsetDateTime.ofInstant(transaction.eventTimestamp(), ZoneOffset.UTC));
            statement.setString(3, transaction.currencyCode());
            statement.setBigDecimal(4, transaction.amount());
            statement.setObject(5, OffsetDateTime.ofInstant(ingestedAt, ZoneOffset.UTC));
            return statement;
        };
    }

    private static boolean hasSameTransactionContent(
            StoredTransaction stored,
            CompletedTransaction transaction) {
        return stored.eventTimestamp().equals(transaction.eventTimestamp())
                && stored.currencyCode().equals(transaction.currencyCode())
                && stored.amount().compareTo(transaction.amount()) == 0;
    }

    private record StoredTransaction(Instant eventTimestamp, String currencyCode, BigDecimal amount) {
    }
}
