# Redis minute bucket storage

## Runtime configuration

Kafka ingestion writes to Redis and the aggregate endpoint reads Redis. Use Redis 7.0 or newer
for the [Lua ACL check API](https://redis.io/docs/latest/develop/interact/programmability/lua-api/).
Configure a standalone Redis primary with Spring Boot’s `SPRING_DATA_REDIS_HOST` and `SPRING_DATA_REDIS_PORT` settings
(defaults `localhost:6379`) or `SPRING_DATA_REDIS_URL`. Spring Boot’s Redis credentials and TLS
settings also apply. The default application connect and command timeouts are both two seconds.
Route all reads and writes to the same primary and keep application and Redis clocks aligned.
Configure `maxmemory-policy noeviction` and size the primary for the retained keys plus operating
headroom. Evicting a serving hash could turn a partial aggregate into an apparent success, and
evicting an event marker could allow double counting.

Kafka and Redis are the service's infrastructure dependencies. Redis is the sole aggregate store.
Redis key expiration handles bucket and marker retention. See [ADR 0005](../../../../../../../../docs/adr/0005-redis-minute-bucket-aggregate.md)
for the cutover and bounded minute-bucket storage design.

## Writes

`RedisMinuteBucketWriter.append(eventId, eventTimestamp, currencyCode, minorUnits, ingestedAt)`
is the original storage test seam and accepts validated fields. It returns `SKIPPED` for events outside `[ingestedAt - 24h, ingestedAt)`
or buckets past their Redis expiry. The script compares the eligible event’s canonical UTC
timestamp, currency, and integer minor units against its event marker. A matching marker returns
`DUPLICATE`, a different marker returns `CONFLICT`, and a new marker and its bucket updates return
`INSERTED`. Duplicate and conflicting deliveries leave totals, ingestion times, and expiry
unchanged. The marker and bucket changes run in one Redis script. Before the first mutation,
the script validates the expiry arguments, checks key types via its reads, and checks the ACL
for every write using the exact command and arguments. Redis write failures and unconfirmed write results propagate as `RedisWriteFailedException`.
The Kafka error handler retries these failures with a one-second fixed backoff and no retry
limit, leaving the failed source record uncommitted.

## Generation namespaces

`RedisAggregateNamespace` identifies a generation independently of its serving or rebuilding role.
Generation IDs are case-sensitive, 1–64 ASCII letters, digits, underscores or hyphens. The
reserved ID `v1` identifies `RedisAggregateNamespace.LEGACY`. The original writer and reader methods select this namespace as a storage test seam. The explicit overloads `append(namespace, ...)` and
`currentAggregate(namespace)` select a single generation for the entire operation.

For the UTC epoch minute `m` containing the event timestamp, the script uses these keys.

| Key | Value |
| --- | --- |
| `transaction:aggregate:v1:minute:<m>` | Hash of currency code → whole-minute aggregate |
| `transaction:aggregate:v1:minute:<m>:prefix` | Hash of `<currency>:<offset-prefix>` → aggregate for that prefix |
| `transaction:aggregate:v1:event:<event-id>` | String `<encoded event timestamp>\|<currency>\|<minor units>` |

For any other generation ID `g`, the equivalent keys are:

| Key | Value |
| --- | --- |
| `transaction:aggregate:v1:generation:<g>:minute:<m>` | Whole-minute hash |
| `transaction:aggregate:v1:generation:<g>:minute:<m>:prefix` | Offset-prefix hash |
| `transaction:aggregate:v1:generation:<g>:event:<event-id>` | Event fingerprint marker |

An identical event ID in distinct generations has independent deduplication and conflict
checks. A fresh generation therefore starts empty and can receive a replay without modifying
the legacy aggregate. All three key types use the existing expiry rules in every generation.
The record-aware writer also stores `history:<event-id>` with logical marker expiry, partition
and fingerprint for seven days, supporting historical conflict evaluation. The separate
`route:<event-id>` key retains the observed partition and latest trusted admission timestamp
for seven days from the last valid delivery, including ignored events. Routing and admission
order incompatibility invalidate the ready control record in the fenced script. The persistent `transaction:aggregate:v1:offset-state` hash contains the current generation,
absolute rebuild deadline, approved admission timestamp type, covered replay offsets,
per-partition applied live offsets, and conflict outcomes keyed by
partition and offset. Acquisition atomically resets the hash for the new generation. Writes
check its generation and save the applied offset and outcome in the projection script; only
conflicts require an individual outcome field. The hash remains available for the whole serving
generation.
There are no permanent per-generation data keys in this layout. Allocate unique, never-reused IDs
for future rebuild attempts and budget for overlapping generations until retained keys expire.

The Kafka handler selects the authoritative ready generation using record-aware `appendActive`.
This path uses the record's Kafka timestamp as durable admission time and reconstructs logical
marker history even if its serving bucket has expired. The script checks readiness and generation atomically with the marker and bucket update, including skipped
valid records. Candidate writes via `appendCandidateBatch` use bounded Redis pipelines of individual
lease-fenced Lua operations. The Redis credentials need SCRIPT LOAD and EVALSHA permission in
addition to the commands used by the live writer. The owner validates every returned result
before reading another replay batch. The API uses `currentActiveAggregate` and validates the
generation before and after the bucket reads. Explicit storage methods are retained for storage tests.

Each hash field value is `<decimal minor-unit total>|<latest ingestion time>`. The ingestion time is 17
decimal digits for epoch seconds shifted by subtracting Java's `Instant.MIN.getEpochSecond()`,
followed by 9 decimal digits for nanoseconds. Compare these strings lexicographically. To decode,
add `Instant.MIN.getEpochSecond()` back to the seconds. The writer adds amounts as decimal
integers without converting the total to a Redis or Lua number.

The offset is nanoseconds since the start of the minute, padded to 11 digits. Each write updates
every nonempty prefix of that offset, so multiple events can share one field. Both hashes expire
at minute start plus 24 hours and one minute. Late events use the same fixed bucket expiry.
Each marker expires 48 hours after the original event timestamp, rounded up to a millisecond.
This continues to detect conflicting reuse after the original bucket expires.

There are up to two bucket hashes per retained minute and one serving marker per retained event.
The seven-day history markers add one key per accepted ID in the retained history, and
the route markers add one key per valid ID delivered during that period. Prefix storage
grows with the number of distinct event offsets per currency, with up to 11 new fields per
inserted event.

## Rebuild coordination

`RedisRebuildCoordination` is an isolated primitive for a single Redis primary. Its authoritative
key is `transaction:aggregate:v1:control`, outside all bucket and marker key families. The
persistent string record is `status|generation|owner-token|expires-at-ms`. A missing record means
`UNINITIALIZED`. `rebuilding|g|token|expiry` identifies a candidate with a lease, and
`rebuilding|g||0` identifies an abandoned candidate. `ready|g||0` names the serving generation.
The key itself has no TTL. The lease expires logically when the primary's `TIME` in milliseconds
reaches its stored expiry. Lease safety assumes the authoritative primary clock does not move
backward across a lease expiry. Keep clocks synchronized, avoid backward clock steps, and
invalidate the control record after a primary clock rollback or failover with uncertain time. An expired record remains rebuilding, and inspection reports no live
owner or expiry. A corrupt record or Redis error fails the operation.

- `tryAcquire(ttl)` generates independent UUIDs for the candidate generation and owner token.
  It returns a lease only if there is no unexpired owner. The successful transition atomically
  records the candidate and invalidates readiness, even when the previous state was ready.
- `tryAcquireUnavailable(ttl)` is the scheduled runtime acquisition. It atomically declines
  acquisition when a generation is ready or another owner has a live lease.
- `renew(lease, ttl)` renews from Redis time only if that exact candidate/token pair still owns a
  live lease. TTL is bounded to 1 ms through 10 minutes, with sub-millisecond fractions rounded down.
  Renewal cannot extend the absolute ten-minute server-time recovery deadline set at acquisition.
- `release(lease)` abandons the candidate and consumes its live lease. Expiry and release both leave
  the aggregate unavailable. Takeover always acquires a fresh generation.
- `markReady(lease)` consumes a live lease and records its candidate as ready in one transition.
  The caller must first establish replay completion and catch-up, then coordinate the ingestion
  handoff. The runtime overload records the drained partition boundary during promotion.
- `inspect()` returns a snapshot of the status, generation and any live lease and expiry. It can
  establish ownership at observation time via `State.owns(lease)`. A denied transition returns
  false (or an empty acquisition result). Redis failures propagate, so a lost response leaves the
  caller uncertain whether a transition committed; inspection can resolve the current state.

`redis/rebuild-control.lua` reads and validates the control record, obtains Redis server time,
then performs one control `SET` on a successful transition. Acquisition resets the offset
state and promotion records the per-partition replay coverage in that same script. Candidate writers evaluate the
same ownership predicate within their bucket/marker mutation script, using the control key as a
script key: the record must be rebuilding, the stored generation and token must equal the
candidate and owner supplied by the caller, and expiry must be strictly greater than Redis time.
Perform this check before any write, with the selected generation's own data keys. Active writers
must similarly require ready status and the expected generation within their mutation script.
Inspection followed by a separate write is subject to takeover or promotion between commands.
Promotion uses the same live candidate/owner test. Readers must validate readiness and generation
around their selected-generation read attempt before returning results.

If Redis loses the control key, inspection reports uninitialized even when some aggregate keys
survive, and no old lease can renew, release, write under the fence or promote. A fresh
acquisition starts a new candidate. Full Redis loss likewise starts a fresh build. This protocol
assumes a single authoritative primary, no eviction, and that partial data loss or rollback of
Redis persistence is handled by invalidating the control record and rebuilding. UUID generation
IDs must never be reused. Expired or abandoned data keys age out under the existing retention rules.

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

The reader supplies the nominal UTC bounds, with the window end also serving as the
calculation time. Totals are summed as `BigInteger` minor units and returned as canonical decimal
strings using each currency's precision. The latest included ingestion timestamp is `null` for
an empty totals map. `RedisAggregateUnavailableException` signals Redis read failure or exhaustion
of the three-attempt rollover budget and maps to HTTP 503 with `redis_unavailable`.

## Prefix capacity

In the review measurements on Redis 8.10.3 with uniformly distributed nanosecond offsets and
ten currencies, the average minute used 6,681 prefix fields and 484,289 bytes (about 665 MiB
per day at that rate). A burst minute used 530,701 prefix fields and 46,367,337 bytes.

PR 01.4 sampled Redis 8.12.2 with `noeviction` using the cutover Lua script. The synthetic workload
inserted 84,888 unique events with 32-character IDs and 4,238 duplicate deliveries. It used ten
currencies with 65% USD or EUR, uniformly distributed offsets within each event minute at mixed
precision (70% milliseconds, 25% microseconds, 5% nanoseconds), and a log-normal distribution of
positive amounts in minor units. About 10% of events had a simulated delivery delay of 10 seconds
to five minutes. Events and duplicate deliveries were applied in simulated ingestion order using
a pipeline. The table shows `MEMORY USAGE` for the hashes and a sample of 100 event markers.

| Event-minute sample | Unique events per minute | Prefix fields | Prefix bytes | Summary bytes |
| --- | ---: | ---: | ---: | ---: |
| Daily average rate, mean of 12 minutes | 694 | 6,491 | 478,000 | 473 |
| One minute at the provisional sustained rate | 6,960 | 58,032 | 4,240,252 | 484 |
| One minute at the provisional burst rate | 69,600 | 485,870 | 35,538,710 | 494 |

Each sampled marker reported 132 bytes. Redis `used_memory` rose by 55.8 MB for the full sample.
With roughly 24 hours of buckets and 48 hours of markers, estimated key memory is 0.89 GiB at
one million events per day, 1.09 GiB if five average minutes within the bucket window are replaced
by burst minutes, and 8.15 GiB if every minute in the retained period is at 116 events per second.
At one million events per day, the second day of markers costs about 126 MiB in measured key bytes.
Add headroom for expiry and key dictionaries,
allocator fragmentation, client buffers, any persistence or replication, and producer variability.
These estimates predate the seven-day history and routing markers and recovery metadata. They depend on
the actual timestamp, currency, amount, and ID distributions. The sample
does not establish RSS at a full retained window, concurrent Kafka and HTTP throughput, latency,
freshness, or replay and recovery time. Issue 07 tracks those deployment measurements.

The two hashes use a shared expiry. Only the end minute needs prefixes for a rolling
read. If measurements warrant shorter retention, prefixes could expire at minute end or
after a short grace period while summary hashes retain their full window. This saves memory
across completed minutes. Capacity still needs to cover the active burst minute. Shorter
retention relies on the reader rejecting attempts that span turnover and on the writer using
the Redis clock to avoid recreating expired prefix hashes during late writes or replay. Verify
exact upper-bound filtering with concurrent writes at turnover before adopting a separate prefix
expiry.
