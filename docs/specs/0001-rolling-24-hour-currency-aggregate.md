# Rolling 24-Hour Currency Aggregate

- **Status:** Historical draft for the original relational design. See [ADR 0005](../adr/0005-redis-minute-bucket-aggregate.md) for the current design.
- **Implementation:** Spring Boot 4.2.0, Java 21, Maven
- **Original decision records:** [ADR 0001](../adr/0001-rolling-24-hour-transaction-aggregate.md), [ADR 0002](../adr/0002-relational-event-ledger.md), [ADR 0003](../adr/0003-spring-boot-service.md)

## Problem Statement

API consumers need a reliable view of the total value of completed transactions during the most recent 24 hours, separated by currency. The endpoint is publicly accessible without authentication. Consumers need late events included when still inside the window and duplicate Kafka deliveries counted only once.

## Solution

Build one Spring Boot service that consumes completed-transaction events from Kafka, stores eligible events in a relational table, and serves a `GET` endpoint that calculates the currency totals from that table at request time.

## User Stories

1. As an API consumer, I want the current 24-hour total for each currency so that I can use recent transaction activity without combining unlike currencies.
2. As an API consumer, I want the response to include the exact UTC window boundaries and calculation time so that I know what period the totals represent.
3. As an API consumer, I want totals returned as exact canonical decimal strings so that client-side floating-point rounding does not alter monetary values.
4. As an API consumer, I want a successful response with an empty totals map when no completed transactions qualify so that an empty period is distinguishable from a service failure.
5. As an API consumer, I want late-arriving events included when their event timestamps remain inside the current window so that the result reflects eligible transactions regardless of delivery order.
6. As a transaction producer, I want redelivery of an identical event to have no effect so that Kafka retries do not inflate totals.
7. As an operator, I want malformed events and conflicting reuse of an event ID sent to a dead-letter topic with their original payload and a failure reason so that bad records can be investigated without blocking valid records.
8. As an operator, I want transient database write failures retried and Kafka offsets committed only after a successful insert so that events are not silently lost.
9. As an API consumer, I want the service to return `503 Service Unavailable` with a machine-readable error when the database cannot serve the aggregate so that I do not mistake stale data for a current result.
10. As a service operator, I want event rows retained for a bounded period and removed after their event time is more than 48 hours old so that data remains available for the 24-hour query plus an operational buffer.
11. As a service operator, I want event visibility within 10 seconds and API response time below 500 ms at p95 under the initial load assumptions so that consumers receive timely results.

## Implementation Decisions

### Service and Integration

- Implement the API and Kafka consumer in one Spring Boot service. Keep their responsibilities separable so they can be split or scaled independently later.
- Use Spring Boot 4.2.0, Java 21, and Maven. Runtime configuration and hosting follow platform standards.
- Keep the Kafka wire encoding aligned with the producer's existing serializer and schema. Map its logical fields to `event_id`, `event_timestamp`, `currency`, and `amount`.
- Consume only completed transaction events. Refunds, reversals, currency conversion, user-selectable windows, and historical reporting are out of scope.

### Event Ingestion and Persistence

- Validate the event ID, ISO 8601 event timestamp with explicit timezone, uppercase ISO 4217 currency code, and positive decimal amount.
- Parse the amount with `BigDecimal` and preserve its value without rounding or service-side currency-scale validation.
- Normalize timestamps to UTC. Ignore future-dated events and events already outside the current 24-hour window.
- Persist eligible events to a relational table with the stable event ID as a unique key, plus event timestamp, currency, exact decimal amount, and ingestion timestamp. Use a decimal-capable database type such as `NUMERIC` or `DECIMAL`.
- Prefer the organization's existing relational database; use PostgreSQL if the project is greenfield. Index event timestamp for the window query and verify the final indexes against the selected database's query plan.
- Treat a repeated event ID with matching transaction content as a no-op. Send an event that reuses an ID with conflicting content to the dead-letter topic.
- Send malformed or incomplete events to the dead-letter topic with the original payload and failure reason. Retry transient database failures and commit Kafka offsets only after the database insert transaction succeeds.
- Retain event rows for 48 hours after event time. Use the platform's standard dead-letter retention and manual repair/replay process.

### Aggregate API

- Expose `GET /v1/transactions/aggregate` publicly without requiring authentication.
- Accept no query parameters in v1. Capture request time once and query events with `event_timestamp >= request_time - 24 hours` and `event_timestamp < request_time`, grouped and summed by currency.
- Return UTC RFC 3339 `window_start_utc`, `window_end_utc`, `calculated_at_utc`, `last_updated_utc`, and a `totals` map keyed by currency code. `last_updated_utc` is the UTC ingestion time of the newest included event, or `null` when no event qualifies.
- Serialize totals as plain decimal strings, without exponent notation or unnecessary trailing zeroes. Return an empty map with a successful response when the window has no qualifying events.
- Return `503 Service Unavailable` with a machine-readable error when the database is unavailable. Assume database recovery preserves committed event rows; database-loss recovery and startup Kafka replay are deferred.
- Use the existing platform's relational database, Kafka schema, and dead-letter policies where available. If no platform standard exists, PostgreSQL is the default database recommendation.

### Initial Capacity Assumptions

- Average 100,000 events per day.
- Provisional peak rate is 10 times the average, about 11.6 events per second.
- About one API request per second.
- Event-to-aggregate visibility within 10 seconds.
- API response time under 500 ms at p95.
- Revisit these assumptions with observed traffic. Add pre-aggregation only if measured query performance misses the API target.

## Testing Decisions

- Test externally visible behavior through the HTTP API and Kafka integration seam, rather than testing internal implementation details.
- Preferred primary seam: publish a Kafka event through the producer-compatible schema, persist it through the consumer, and observe the aggregate through the HTTP API using a real relational database test instance.
- Cover window start/end boundaries, late arrivals, future and expired events, exact decimal sums, currency separation, duplicate redelivery, conflicting event IDs, malformed events, empty results, transient database failures, and the `503` response when the database is unavailable.
- Verify that malformed events reach the dead-letter topic with the original payload and failure reason, and that the consumer continues with valid events.
- Database-loss recovery and startup replay are deferred under the assumption that the database recovers with all committed rows.

## Out of Scope

- Refunds, reversals, pending transactions, and currency conversion.
- Custom time ranges, historical queries, and user-specified aggregation windows.
- Pre-aggregated totals in the first version.
- Selecting a hosting provider or public traffic protection controls such as rate limiting.
- Exact dead-letter envelope and non-503 error response schema.

## Further Notes

- **Database recovery assumption:** The initial implementation assumes the relational database recovers with all committed event rows. Rebuilding totals after database loss from Kafka is deferred.
- **Producer compatibility:** Confirm the existing event schema, serializer, and topic before implementation. The event contract describes logical fields, not a required wire encoding.
- **Tracker:** This is a local draft. The `to-spec` workflow can publish it once the project issue tracker and labels are configured.
