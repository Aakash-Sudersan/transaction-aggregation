# ADR-0002: Relational Event Ledger and Query-Time Aggregation

- **Status:** Superseded by [ADR 0005](0005-redis-minute-bucket-aggregate.md)
- **Date:** 2026-12-15

## Context

The service is initially planned for an average of 100,000 completed transaction events per day, with a provisional peak assumption of about 11.6 events per second. The API is initially planned for about one request per second and a response time under 500 ms at the 95th percentile.

The aggregate is a rolling 24-hour window based on event timestamps. Kafka can redeliver events, and events may arrive late while their timestamps are still within the window.

## Decision

- Store valid, eligible transaction events in a relational database event table.
- Prefer the organization's existing relational database. If greenfield, use PostgreSQL as the default.
- Store the stable event ID, event timestamp, currency code, exact decimal amount, and ingestion timestamp. Enforce uniqueness on the event ID to deduplicate Kafka redeliveries.
- Ignore a repeated event ID when its transaction content matches the stored event. Treat reuse of an ID with conflicting content as invalid and send it to the dead-letter topic.
- Use a decimal-capable database type such as `NUMERIC`/`DECIMAL` for amounts.
- Preserve the producer's exact amount; do not round it or validate its scale against a currency-specific rule.
- Serialize API totals as plain decimal strings without exponent notation or unnecessary trailing zeroes.
- On each API request, capture the request time once and calculate the currency totals from rows whose event timestamps fall within the inclusive-start, exclusive-end 24-hour window. Group by currency and sum the amounts.
- Ignore future-dated events and events already outside the rolling window when they are consumed.
- As an initial operating default, retain stored rows for 48 hours after event time, providing a 24-hour buffer after they leave the aggregate window.
- Start with an index on event timestamp and a unique constraint on event ID; validate index details against the actual query plan.
- Set `last_updated_utc` to the UTC ingestion time of the newest event included in the result, or `null` when no events qualify. Set `calculated_at_utc` to the UTC response calculation time.
- Do not maintain pre-aggregated rolling totals in the first version. Revisit pre-aggregation if measured query performance misses the response-time target.

## Consequences

- Late events are included by the same event-time query as on-time events, provided they are still inside the current window.
- The query workload grows with the number of qualifying events. At the planning volume, the window contains about 100,000 rows, and the initial API rate is about one request per second.
- The event table is the source of truth and can support rebuilding or validating aggregates.
- The consumer should commit Kafka offsets only after the database insert transaction succeeds. A redelivery after a successful insert is harmless because of the unique event ID.
- Send malformed or incomplete events to a dead-letter topic with the original payload and failure reason; retry transient database failures.
- Query performance must be checked against the actual relational database, indexes, and hardware before claiming the latency target is met.
- If the database is unavailable, the API returns `503 Service Unavailable` with a machine-readable error rather than stale totals.
- Deploy the API and Kafka consumer as one service initially; keep their responsibilities separable so they can be scaled independently if needed.

## Deferred Decisions

- Concrete database product and hosting environment, subject to existing platform standards.
- Public endpoint traffic controls and deployment-level abuse protection, if needed.
- Dead-letter retention and operational recovery details, following the platform standard.
- Exact index details, to be checked against query plans in implementation.
- Whether measured query latency requires pre-aggregation.
