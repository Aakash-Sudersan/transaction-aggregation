# ADR-0001: Rolling 24-Hour Currency Aggregates

- **Status:** Accepted
- **Date:** 2026-12-15

## Context

The service consumes Kafka events for completed transactions and exposes the aggregate transaction value for the most recent 24 hours, grouped by currency. Events contain a stable unique ID, event timestamp, currency, and transaction amount.

## Decision

- Calculate a rolling window from the API request time back 24 hours.
- Use UTC timestamps. The exact window starts 24 hours before the request time and excludes events at request time. Aggregation uses complete minute buckets, so the first bucket can include events timestamped up to one minute before the exact window start. Ignore future-dated events.
- Require event timestamps to be ISO 8601 values with an explicit timezone, normalized to UTC by the service.
- Include late-arriving events when their event timestamps fall inside the current window.
- Consume completed transactions only. Refunds and reversals are out of scope.
- Count each stable event ID once, including Kafka redeliveries.
- Require a positive transaction amount and an uppercase ISO 4217 currency code. Validate that the amount is exactly representable at that currency's ISO 4217 minor-unit precision; redundant trailing zeroes are allowed.
- Convert accepted amounts to integer minor units without rounding and serialize totals as canonical decimal strings.
- Send malformed events, missing-field events, and conflicting event-ID reuse to a dead-letter topic with the original payload and failure reason. Retry transient Redis failures while continuing to process valid events.
- Do not convert between currencies.
- Expose only the current rolling 24-hour aggregate in the first version.
- Expose the API publicly without requiring authentication.
- Return a currency-keyed map whose totals are canonical decimal strings in plain notation, with no exponent and unnecessary trailing zeroes removed. Return an empty map if there are no qualifying transactions.
- Include `window_start_utc`, `window_end_utc`, `last_updated_utc`, and `calculated_at_utc` in the response. With query-time aggregation, `last_updated_utc` is the UTC ingestion time of the newest event included in the result; it is `null` when there are no transactions in the window. `calculated_at_utc` is when the API produced the response.
- Aim for near-real-time results, with provisional numeric targets below.

## Initial Traffic and Performance Assumptions

- Expected average: 100,000 events per day (about 1.16 events per second).
- Provisional burst assumption: 10 times the average rate, or about 11.6 events per second.
- Provisional API request rate: 1 request per second.
- Target event-to-aggregate visibility: within 10 seconds.
- Target API response time: under 500 ms at the 95th percentile.
- Revisit these assumptions when actual traffic data is available.

## Consequences

- Decimal strings preserve exact totals for API clients that may not represent JSON numbers precisely.
- Stable event IDs are required to deduplicate redeliveries.
- Late events can change a previously returned aggregate while they remain within the rolling window.
- The event producer and consumer need to follow the documented timestamp, ID, currency, amount, and completed-transaction contract.
- The 100,000-events-per-day volume and latency targets are planning assumptions and should be revisited with observed traffic.

## Deferred Decisions

- Peak event rate, beyond the provisional burst assumption.
- API request rate, beyond the provisional placeholder.
- Hosting environment, following existing platform standards.
