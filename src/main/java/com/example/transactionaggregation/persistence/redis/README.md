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

For PR 01.3, batch `HGETALL` for the full minute hashes beginning at the minute containing the
window start, which intentionally rounds the lower bound down. If the exclusive window end is
minute-aligned, stop before that minute. Otherwise, get the currencies in the end minute from
its summary hash and batch an `HMGET` of the prefix fields strictly below the end offset. For
each digit of the end offset, take the preceding digits followed by any smaller digit. These
prefixes partition all eligible offsets and exclude the end offset itself, even when writes
occur after the window end was chosen. Sum only the selected fields and take their maximum
ingestion timestamp along with those of full buckets. Read the upper-minute currency list and
prefix values in one Redis operation if they must reflect the same write state.

Use the same captured window throughout each read attempt. Check the UTC minute against the
serving Redis clock before the first bucket read and after the last, including the upper-minute
lookup. If either check differs from the captured window end's minute, discard the entire
attempt. The oldest required hash can expire during rollover, and a missing hash also represents
an empty minute. Retry with freshly captured bounds and return `503 Service Unavailable` if the
bounded retry budget is exhausted. Test a read that captures its window just before turnover
and fetches the oldest bucket after expiry. Verify that the partial result is discarded and the
retry uses fresh bounds. Also test that repeated rollover exhausts the budget and returns 503.
This check assumes a single Redis primary and clocks aligned with Redis for expiry.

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
