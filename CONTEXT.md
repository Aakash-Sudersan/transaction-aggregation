# Transaction Aggregation Context

## Purpose

Provide a public API, with no authentication required, that returns the sum of completed transaction amounts in the current rolling 24-hour window, grouped by currency.

## Agreed Behavior

- The window is UTC, inclusive at its start and exclusive at request time.
- Include late events while their event timestamps remain inside the current window. Ignore future-dated and already-expired events.
- Consume completed transactions only. Refunds and reversals are out of scope.
- Count an event ID once. Ignore redelivery of identical transaction content; quarantine reuse of an ID with conflicting content.
- Preserve exact positive decimal amounts with `BigDecimal`; do not round or impose currency-specific scale validation in this service.
- Return an empty totals map when the window contains no events. Do not convert currencies.

## Initial Architecture

- Build the service with Spring Boot 4.2.0 and Java 21, using Maven.
- Consume Kafka events into a relational event table with a unique event ID.
- Calculate currency totals from the event table on each API request.
- Use a dead-letter topic for malformed events and conflicting event IDs. Retry transient database failures and commit Kafka offsets only after successful database writes.
- Expose the aggregate API publicly without authentication.
- If the database is unavailable, return `503 Service Unavailable` with a machine-readable error instead of stale totals.
- Assume the relational database recovers with all committed event rows after an outage. Resume Kafka consumption from committed offsets; database-loss recovery and Kafka replay/backfill are deferred.
- Prefer the organization's existing relational database. If this is greenfield, PostgreSQL is the recommended database default.
- Recommended initial retention: keep event rows for 48 hours after event time, giving a 24-hour operational buffer beyond the aggregation window.
- Recommended deployment: one service for the API and Kafka consumer at first, with clear component boundaries so they can be split or scaled independently if needed.

## Initial Targets

- Average 100,000 events per day; provisional peak 10 times the average (about 11.6 events per second).
- About one API request per second.
- Event visibility within 10 seconds.
- API response time under 500 ms at the 95th percentile.

These are planning assumptions to revisit with observed traffic. Pre-aggregation is a later option if query performance misses the API target.

## Deferred Platform Details

- Confirm whether an existing organization stack or producer schema governs the implementation.
- Select the concrete database product and hosting environment from available platform standards.
- Use the platform's standard Kafka dead-letter retention and manual repair/replay process.
- Define the complete API error-body schema and the exact dead-letter envelope during implementation.
