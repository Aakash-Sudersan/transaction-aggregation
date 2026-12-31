# ADR-0005: Redis Minute Buckets and Exact Currency Minor Units

- **Status:** Accepted
- **Supersedes:** [ADR 0002](0002-relational-event-ledger.md) and the boundary, precision, and persistence decisions in [ADR 0001](0001-rolling-24-hour-transaction-aggregate.md)

## Context

The scaling plan calls for higher event volume and GET traffic. Persisting each event in a relational ledger and scanning event rows for each request ties the cost of each query to the size of the active event window.

## Decision

- Use Kafka as the source of completed transaction events and Redis as the sole aggregate store. The service depends on Kafka and Redis. This project had no production data to migrate and the cutover removes the relational ledger.
- Validate positive amounts against the currency's ISO 4217 minor-unit precision. Convert amounts to exact integers, aggregate per currency, and serialize totals as canonical decimal strings.
- Apply eligible events to UTC event-time minute buckets with one Redis script that checks the event ID marker and updates the bucket. Identical redelivery while the marker is retained is a no-op. Conflicting reuse of a retained ID goes to the dead-letter topic.
- Consume raw Kafka record values and decode the producer-compatible event DTO inside the listener. Dead-letter malformed, incomplete, invalid and conflicting events with their original bytes and failure reason in Kafka headers. Null Kafka values are invalid and retain their null value. Confirm dead-letter publication with acknowledgements from all in-sync replicas before committing the source offset. Retry failed recovery after one second without a retry limit. Later records on the same partition wait until recovery succeeds. Dead-letter delivery is at least once and may repeat after an uncertain acknowledgement or a failure before the source commit.
- Retry Redis write failures indefinitely with a one-second fixed backoff. The source record remains uncommitted while the write fails. Existing bounded retry and dead-letter handling applies to unrelated failures.
- Expire buckets 24 hours and one minute after the start of their UTC minute. Expire event ID markers 48 hours after the original event timestamp, rounded up to a millisecond.
- Read relevant buckets on demand. Include the full minute containing the nominal window start, which can include stored events less than one minute earlier. Use time-offset prefixes to apply the exclusive request-time boundary exactly.
- Keep the public aggregate endpoint and its nominal UTC window, calculation time, latest included ingestion time, and currency totals. An empty aggregate returns an empty map and a null `last_updated_utc`. Redis read failures and exhausted rollover retries return `503 Service Unavailable` with code `redis_unavailable`.

The Kafka/Redis/HTTP integration tests cover a rejected Redis write and redelivery of the same Kafka record after Redis accepts its first write but before the source offset commits. The latter verifies that the retained marker makes the retry a no-op, preserves totals and `last_updated_utc`, and allows the source offset to commit.

See the [HTTP contract](../contracts/current-aggregate-api.md), [Kafka event contract](../contracts/kafka-completed-transaction-event.md), and [Redis storage notes](../../src/main/java/com/example/transactionaggregation/persistence/redis/README.md) for implementation details.

## Deferred Work

- Issue 04 covers Kafka retention and rebuilding Redis from retained events. Issue 05 covers readiness and pipeline freshness gates. An available but empty Redis store currently returns an empty successful response, including after data loss.
- Issues 06 and 07 cover independent API and consumer scaling and end-to-end measurement of throughput, latency, freshness, and recovery. The [scaling targets](../../CONTEXT.md#scaling-targets) are provisional.
