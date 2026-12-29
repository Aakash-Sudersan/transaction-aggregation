# Rolling 24-Hour Currency Aggregate

**Status:** Draft for review  
**Implementation:** Spring Boot 4.2.0, Java 21, Maven  
**Source of truth:** [Project context](../../CONTEXT.md), [ADR 0001](../adr/0001-rolling-24-hour-transaction-aggregate.md), [ADR 0005](../adr/0005-redis-minute-buckets.md), [ADR 0003](../adr/0003-spring-boot-service.md)

## Problem Statement

API consumers need a reliable view of the total value of completed transactions during the most recent 24 hours, separated by currency. The endpoint is publicly accessible without authentication. Consumers need late events included when still inside the window and duplicate Kafka deliveries counted only once.

## Solution

Build one Spring Boot service that consumes completed-transaction events from Kafka, stores eligible events in Redis UTC minute buckets, and serves a `GET` endpoint that calculates currency totals from the relevant buckets at request time.

## User Stories

1. As an API consumer, I want the current 24-hour total for each currency so that I can use recent transaction activity without combining unlike currencies.
2. As an API consumer, I want the response to include the exact UTC window boundaries and calculation time so that I know what period the totals represent.
3. As an API consumer, I want totals returned as exact canonical decimal strings so that client-side floating-point rounding does not alter monetary values.
4. As an API consumer, I want a successful response with an empty totals map when no completed transactions qualify so that an empty period is distinguishable from a service failure.
5. As an API consumer, I want late-arriving events included when their event timestamps remain inside the current window so that the result reflects eligible transactions regardless of delivery order.
6. As a transaction producer, I want redelivery of an identical event to have no effect so that Kafka retries do not inflate totals.
7. As an operator, I want malformed events and conflicting reuse of an event ID sent to a dead-letter topic with their original payload and a failure reason so that bad records can be investigated without blocking valid records.
8. As an operator, I want transient Redis write failures retried and Kafka offsets committed only after a successful write so that events are not silently lost.
9. As an API consumer, I want the full minute bucket containing the window start included so that minute-bucket aggregation has a documented maximum one-minute boundary approximation.
10. As a service operator, I want bucket and event-deduplication entries retained for a bounded 48 hours so that data remains available for the 24-hour query plus an operational buffer.
11. As a service operator, I want event visibility within 10 seconds and API response time below 500 ms at p95 under the initial load assumptions so that consumers receive timely results.

## Implementation Decisions

### Service and Integration

- Implement the API and Kafka consumer in one Spring Boot service. Keep their responsibilities separable so they can be split or scaled independently later.
- Use Spring Boot 4.2.0, Java 21, and Maven. Runtime configuration and hosting follow platform standards.
- Keep the Kafka wire encoding aligned with the producer's existing serializer and schema. Map its logical fields to `event_id`, `event_timestamp`, `currency`, and `amount`.
- Consume only completed transaction events. Refunds, reversals, currency conversion, user-selectable windows, and historical reporting are out of scope.

### Event Ingestion and Persistence

- Validate the event ID, ISO 8601 event timestamp with explicit timezone, uppercase ISO 4217 currency code, and positive decimal amount.
- Validate the positive amount against the currency's ISO 4217 minor-unit precision, allowing redundant trailing zeroes. Convert it to integer minor units without rounding.
- Normalize timestamps to UTC. Ignore future-dated events and events already outside the current 24-hour window.
- Persist eligible events in Redis UTC minute buckets with atomic stable event-ID deduplication, event timestamp, currency, integer minor units, and ingestion timestamp.
- Treat a repeated event ID with matching transaction content as a no-op. Send an event that reuses an ID with conflicting content to the dead-letter topic.
- Send malformed or incomplete events to the dead-letter topic with the original payload and failure reason. Retry transient Redis failures and commit Kafka offsets only after the Redis write succeeds.
- Expire bucket and deduplication entries after 48 hours. Use the platform's standard dead-letter retention and manual repair/replay process.

### Aggregate API

- Expose `GET /v1/transactions/aggregate` publicly without requiring authentication.
- Accept no query parameters in v1. Capture request time once, then read complete UTC minute buckets covering the exact 24-hour interval. The first bucket may include events up to one minute before the exact `window_start_utc`; filter event timestamps at or after `window_end_utc` out of the end bucket.
- Return UTC RFC 3339 `window_start_utc`, `window_end_utc`, `calculated_at_utc`, `last_updated_utc`, and a `totals` map keyed by currency code. `last_updated_utc` is the UTC ingestion time of the newest included event, or `null` when no event qualifies.
- Sum integer minor units and serialize totals as plain canonical decimal strings, without exponent notation or unnecessary trailing zeroes. Return an empty map with a successful response when no buckets qualify.

### Initial Capacity Assumptions

- Average 100,000 events per day.
- Provisional peak rate is 10 times the average, about 11.6 events per second.
- About one API request per second.
- Event-to-aggregate visibility within 10 seconds.
- API response time under 500 ms at p95.
- Revisit these assumptions with observed traffic. Add pre-aggregation only if measured query performance misses the API target.

## Testing Decisions

- Test externally visible behavior through the HTTP API and Kafka integration seam, rather than testing internal implementation details.
- Preferred primary seam: publish a Kafka event through the producer-compatible schema, store it through the consumer, and observe the aggregate through the HTTP API using real Kafka and Redis test containers.
- Cover minor-unit precision validation, exact integer sums, currency separation, the first-bucket approximation, late arrivals, future and expired events, duplicate redelivery, conflicting event IDs, malformed events, empty results, and transient Redis failures.
- Verify that malformed events reach the dead-letter topic with the original payload and failure reason, and that the consumer continues with valid events.
- Redis-loss recovery and startup replay are deferred.

## Out of Scope

- Refunds, reversals, pending transactions, and currency conversion.
- Custom time ranges, historical queries, and user-specified aggregation windows.
- Relational event ledger and pre-aggregated totals in the first version.
- Selecting a hosting provider or public traffic protection controls such as rate limiting.
- Exact dead-letter envelope and non-503 error response schema.

## Further Notes

- **Redis recovery assumption:** Rebuilding aggregates after Redis data loss from Kafka is deferred.
- **Producer compatibility:** Confirm the existing event schema, serializer, and topic before implementation. The event contract describes logical fields, not a required wire encoding.
- **Tracker:** This is a local draft. The `to-spec` workflow can publish it once the project issue tracker and labels are configured.
