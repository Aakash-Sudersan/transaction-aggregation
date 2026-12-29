# Transaction aggregation

The service consumes completed transactions from Kafka, stores eligible events in Redis UTC minute buckets, and serves a rolling 24-hour aggregate at `GET /v1/transactions/aggregate`.

Amounts must be positive and representable at the ISO 4217 currency's minor-unit precision. The consumer converts accepted amounts to integer minor units without rounding. The endpoint returns totals as canonical decimal strings and includes the UTC window start, end, calculation time, last update time, and totals map. An empty window returns HTTP 200 with an empty `totals` map and `last_updated_utc: null`.

Aggregation reads complete UTC minute buckets on demand. As a result, the bucket containing the exact rolling-window start can include events up to one minute older than that start; entries timestamped at or after the exact window end are excluded. Currency precision follows the ISO 4217 minor-unit scale; redundant trailing zeroes are accepted because they do not change the represented value. Redis bucket and event-deduplication entries expire after 48 hours.

Run locally with Redis on `localhost:6379` and Kafka on `localhost:9092`, or set `REDIS_HOST`, `REDIS_PORT`, and `KAFKA_BOOTSTRAP_SERVERS`.
