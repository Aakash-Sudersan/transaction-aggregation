# Transaction aggregation

The service consumes completed transactions from Kafka, stores eligible events in Redis UTC minute buckets, and serves a rolling 24-hour aggregate at `GET /v1/transactions/aggregate`.

Amounts must be positive and representable at the ISO 4217 currency's minor-unit precision. The consumer converts accepted amounts to integer minor units without rounding. The endpoint returns totals as canonical decimal strings and includes the UTC window start, end, calculation time, last update time, and totals map. An empty window returns HTTP 200 with an empty `totals` map and `last_updated_utc: null`.

Aggregation reads complete UTC minute buckets on demand. As a result, the bucket containing the exact rolling-window start can include events up to one minute older than that start; entries timestamped at or after the exact window end are excluded. Currency precision follows the ISO 4217 minor-unit scale; redundant trailing zeroes are accepted because they do not change the represented value. Redis bucket and event-deduplication entries expire after 48 hours.

Run locally with Redis on `localhost:6379` and Kafka on `localhost:9092`, or set `REDIS_HOST`, `REDIS_PORT`, and `KAFKA_BOOTSTRAP_SERVERS`.

## Run the API and consumer independently

The default profile runs both HTTP serving and Kafka ingestion for local development. Use the `api` profile for HTTP-only instances and the `consumer` profile for ingestion-only instances. Both roles share the same Redis configuration and aggregate contract.

```sh
mvn spring-boot:run -Dspring-boot.run.profiles=api
mvn spring-boot:run -Dspring-boot.run.profiles=consumer
```

Run each command as its own process or service. Set the API process count and resource limits independently from the consumer process count and resource limits in the environment that runs them. The `api` profile disables the Kafka listener; the `consumer` profile disables the web server. Configure consumer parallelism with `KAFKA_CONSUMER_CONCURRENCY` (default `1`).

Kafka assigns each topic partition to at most one consumer in a consumer group. Additional consumer instances or listener threads can use available partitions, but capacity above the topic's partition count stays idle. All consumer instances must use the same `KAFKA_CONSUMER_GROUP`; Redis event-ID deduplication keeps redelivery and concurrent duplicate delivery from increasing totals more than once.
