# Transaction Aggregation Context

## Purpose

Provide a public API, with no authentication required, that returns the sum of completed transaction amounts in the current rolling 24-hour window, grouped by currency.

## Agreed Behavior

- The exact rolling window is UTC, inclusive at its start and exclusive at request time. Aggregation reads complete UTC minute buckets, so the bucket containing `window_start_utc` may include events up to one minute before that exact instant.
- Include late events while their event timestamps remain inside the current window. Ignore future-dated and already-expired events.
- Consume completed transactions only. Refunds and reversals are out of scope.
- Count an event ID once. Ignore redelivery of identical transaction content; quarantine reuse of an ID with conflicting content.
- Accept positive amounts only when exactly representable at the ISO 4217 currency's minor-unit precision. Convert accepted values to integer minor units without rounding; permit redundant trailing zeroes in the input.
- Return an empty totals map when the window contains no events. Do not convert currencies.

## Initial Architecture

- Build the service with Spring Boot 4.2.0 and Java 21, using Maven.
- Consume eligible Kafka events into Redis UTC minute buckets with event-ID deduplication.
- Calculate currency totals from relevant Redis buckets on each API request.
- Use a dead-letter topic for malformed events and conflicting event IDs. Retry transient Redis failures and commit Kafka offsets only after successful Redis writes.
- Expose the aggregate API publicly without authentication.
- Redis bucket and deduplication entries expire after 48 hours.
- Recommended deployment: one service for the API and Kafka consumer at first, with clear component boundaries so they can be split or scaled independently if needed.

## Initial Targets

- Average 100,000 events per day; provisional peak 10 times the average (about 11.6 events per second).
- About one API request per second.
- Event visibility within 10 seconds.
- API response time under 500 ms at the 95th percentile.

These are planning assumptions to revisit with observed traffic. Pre-aggregation is a later option if query performance misses the API target.

## Deferred Platform Details

- Confirm whether an existing organization stack or producer schema governs the implementation.
- Select the Redis hosting environment from available platform standards.
- Use the platform's standard Kafka dead-letter retention and manual repair/replay process.
- Define the complete API error-body schema and the exact dead-letter envelope during implementation.
