# Transaction Aggregation Context

## Purpose

Provide a public API, with no authentication required, that returns the sum of completed transaction amounts in the current rolling 24-hour window, grouped by currency.

## Agreed Behavior

- The nominal window is UTC, inclusive at its start and exclusive at request time. Reads round the lower bound down to the minute, so a result can include stored events less than one minute older than the nominal start. The upper bound is exact.
- Include late events while their event timestamps are within the 24-hour window at ingestion. Ignore events older than the ingestion window or at or after the ingestion time.
- Consume completed transactions only. Refunds and reversals are out of scope.
- Keep event ID markers for 48 hours from event time. Ignore eligible redeliveries with identical transaction content and dead-letter eligible deliveries that reuse a retained ID with conflicting content.
- Accept positive amounts exactly representable in the currency's ISO 4217 minor units. Sum integer minor units and return canonical decimal strings. Do not round amounts or convert currencies.
- Return an empty totals map and a null `last_updated_utc` when no transactions qualify.

## Current Architecture

- Build the service with Spring Boot 4.2.0 and Java 21, using Maven.
- Run the HTTP API and Kafka consumer in one service. Kafka supplies completed transactions and Redis stores the serving aggregates in UTC event-time minute buckets.
- Read the relevant Redis buckets on each request. Redis is the sole aggregate store. The service starts with Kafka and Redis and needs no relational database, fallback or data migration.
- Return `503 Service Unavailable` with code `redis_unavailable` if Redis cannot serve the aggregate.
- Retry failed Redis writes with a one-second backoff until processing succeeds. Keep failed records uncommitted.
- Use a dead-letter topic for malformed, incomplete, invalid and conflicting events, preserving the original Kafka value, source metadata and failure reason. Commit the source offset after confirmed dead-letter publication and retry failed publication with a one-second backoff. Dead-letter recovery is at least once and may produce repeated records. The [Kafka event contract](docs/contracts/kafka-completed-transaction-event.md) describes the current retry and payload behavior.

See [ADR 0005](docs/adr/0005-redis-minute-bucket-aggregate.md), the [HTTP contract](docs/contracts/current-aggregate-api.md), and the [Redis storage notes](src/main/java/com/example/transactionaggregation/persistence/redis/README.md).

## Scaling Targets

The provisional targets are one million events per day, about 116 events and 50 GET requests per second sustained, and five-minute bursts of about 1,160 events and 500 GET requests per second. Targets for validation include event visibility within 10 seconds, API response time under 500 ms at p95, and a Redis rebuild within 10 minutes.

## Deferred Work

- Configure the Kafka retention target, rebuild Redis from retained events, and gate aggregate reads on readiness and pipeline freshness.
- Scale the API and consumer independently and benchmark sustained load, bursts, and recovery against the scaling targets.
