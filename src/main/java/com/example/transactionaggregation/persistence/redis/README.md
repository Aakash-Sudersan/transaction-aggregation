# Redis minute bucket storage

`RedisMinuteBucketWriter.append(eventId, eventTimestamp, currencyCode, minorUnits, ingestedAt)`
accepts validated fields. It skips events outside `[ingestedAt - 24h, ingestedAt)` and buckets past
their Redis expiry. A successful append applies one delivery. Issue 02 will use the event ID for an
atomic duplicate/conflict check in the same script as the bucket update. Keep this writer detached
from Kafka until those retry semantics are available.

For the UTC epoch minute `m` containing the event timestamp, the writer updates two hashes atomically.

| Key | Fields |
| --- | --- |
| `transaction:aggregate:v1:minute:<m>` | Currency code → whole-minute aggregate |
| `transaction:aggregate:v1:minute:<m>:prefix` | `<currency>:<offset-prefix>` → aggregate for that prefix |

Each value is `<decimal minor-unit total>|<latest ingestion time>`. The ingestion time is 17
decimal digits for epoch seconds shifted by subtracting Java's `Instant.MIN.getEpochSecond()`,
followed by 9 decimal digits for nanoseconds. Compare these strings lexicographically. To decode,
add `Instant.MIN.getEpochSecond()` back to the seconds. The writer adds amounts as decimal
integers without converting the total to a Redis or Lua number.

The offset is nanoseconds since the start of the minute, padded to 11 digits. Each write updates
every nonempty prefix of that offset, so multiple events can share one field. Both hashes expire
at minute start plus 24 hours and one minute, even when a late event updates them. There are at
most two keys per retained minute. Prefix storage grows with the number of distinct event
offsets per currency, with up to 11 new fields per delivery.

## Rolling reads

`RedisAggregateReader.currentAggregate()` captures a 24-hour window from its application clock.
It pipelines `HGETALL` for 1,440 full minute hashes beginning at the minute containing the
window start, which rounds the lower bound down. If the exclusive window end is minute-aligned,
the pipeline is the only bucket read. Otherwise, one Lua script reads the end minute's
currencies from its summary hash and the selected fields from its prefix hash. For each digit
of the end offset, take the preceding digits followed by any smaller digit. These prefixes
partition all eligible offsets and exclude the end offset itself, even when writes occur after
the window end was captured. The script sees both upper-minute hashes in the same write state.
Full minute reads may observe writes at different points during the pipeline.

The reader checks `TIME` on the serving Redis primary before the pipeline and again after all
bucket reads, including the upper-minute script. If either UTC minute differs from the captured
window end's minute, the reader discards the attempt and captures fresh bounds. The oldest
required hash can expire during rollover, and a missing hash also represents an empty minute.
This check assumes a single Redis primary and clocks aligned with Redis for expiry.

The standalone result supplies the nominal UTC bounds, with the window end also serving as the
calculation time. Totals are summed as `BigInteger` minor units and returned as canonical decimal
strings using each currency's precision. The latest included ingestion timestamp is `null` for
an empty totals map. `RedisAggregateUnavailableException` signals Redis read failure or exhaustion
of the three-attempt rollover budget and is the input for HTTP 503 handling at cutover.

## Prefix capacity

In the review measurements on Redis 8.10.3 with uniformly distributed nanosecond offsets and
ten currencies, the average minute used 6,681 prefix fields and 484,289 bytes (about 665 MiB
per day at that rate). A burst minute used 530,701 prefix fields and 46,367,337 bytes. Before
cutover, measure memory with representative event rates, timestamp and currency distributions,
late arrivals, and replay. Budget for sustained load and bursts. Configure Redis to reject
writes at the memory limit. A silently evicted serving hash can turn an incomplete aggregate
into an apparent success.

Keep the shared expiry for this write seam. Only the end minute needs prefixes for a rolling
read. If measurements warrant shorter retention, prefixes could expire at minute end or
after a short grace period while summary hashes retain their full window. This saves memory
across completed minutes. Capacity still needs to cover the active burst minute. Shorter
retention relies on the reader rejecting attempts that span turnover and on the writer using
the Redis clock to avoid recreating expired prefix hashes during late writes or replay. Verify
exact upper-bound filtering with concurrent writes at turnover before adopting a separate prefix
expiry.
