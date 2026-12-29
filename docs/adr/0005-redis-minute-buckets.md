# ADR-0005: Redis UTC Minute Buckets

- **Status:** Accepted
- **Date:** 2026-12-30
- **Supersedes:** [ADR-0002](0002-relational-event-ledger.md)

## Context

Issue 01 moves the service's eligible event path from a relational ledger to Redis. The existing HTTP contract remains a rolling 24-hour aggregate grouped by currency, with exact monetary totals.

## Decision

- Consume completed transactions from Kafka and store eligible events in Redis UTC minute buckets.
- Require positive amounts exactly representable at the currency's ISO 4217 minor-unit precision. Redundant trailing zeroes are accepted; values are not rounded. Store amounts as integer minor units and sum using integer arithmetic.
- Deduplicate event IDs atomically in Redis. Ignore identical redelivery and reject conflicting reuse through the existing dead-letter path.
- Read the minute buckets covering the rolling window at request time. The full minute containing the exact window start can include events up to one minute before `window_start_utc`; this approximation is part of the API contract. Retain event timestamps in bucket entries and filter out events at or after `window_end_utc`.
- Serialize totals as canonical decimal strings. Preserve the existing UTC calculation/window fields and successful empty-map response.
- Expire bucket and deduplication entries after 48 hours. No relational table migration or dual-write period is required for this repository, which has no production data.

## Consequences

- Reads avoid a relational event table and operate on a bounded set of recent minute buckets.
- The first bucket's documented approximation is visible to API consumers.
- Integer minor units preserve accepted values without rounding and make sums exact.
