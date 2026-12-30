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
most two keys per retained minute and at most 11 prefix fields added per delivery.

For PR 01.3, batch `HGETALL` for the full minute hashes beginning at the minute containing the
window start, which intentionally rounds the lower bound down. If the exclusive window end is
minute-aligned, stop before that minute. Otherwise, get the currencies in the end minute from
its summary hash and batch an `HMGET` of the prefix fields strictly below the end offset. For
each digit of the end offset, take the preceding digits followed by any smaller digit. These
prefixes partition all eligible offsets and exclude the end offset itself, even when writes
occur after the window end was chosen. Sum only the selected fields and take their maximum
ingestion timestamp along with those of full buckets. Read the upper-minute currency list and
prefix values in one Redis operation if they must reflect the same write state. The writer
assumes a single Redis primary and clocks aligned with Redis for expiry.
