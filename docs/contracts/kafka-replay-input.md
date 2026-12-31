# Completed transaction retention and replay input

## Topic provisioning

The application declares `KAFKA_COMPLETED_TOPIC` (default `completed-transactions`) with the following configuration when Spring Kafka creates the topic. Partition count and replication factor use the broker defaults.

| Topic setting | Value |
| --- | --- |
| `retention.ms` | `604800000` (7 days) |
| `cleanup.policy` | `delete` |
| `retention.bytes` | `-1` (no topic-level size limit) |
| `message.timestamp.type` | `LogAppendTime` by default |

Spring Kafka's `spring.kafka.admin.modify-topic-configs` is false. Existing topics retain their settings, including longer retention. Operators of externally provisioned topics can disable application topic creation with `spring.kafka.admin.auto-create=false` and provision the topic before enabling the listener. The replay consumer itself disables automatic topic creation.

Verify the effective configuration on the selected platform with an authorized Kafka admin client, for example `kafka-configs.sh --bootstrap-server <broker> --entity-type topics --entity-name <completed-topic> --describe --all` with the appropriate client security configuration. Check that effective time retention is at least seven days (or unlimited), cleanup policy is delete without compaction, and no byte limit can delete the required history early. Where necessary, have the topic owner raise retention to at least `604800000`, set `cleanup.policy=delete`, and remove restrictive byte limits with `retention.bytes=-1`, preserving any longer existing time retention. Confirm platform maximum retention, byte/storage quotas, tiered storage policies, disk capacity, replication, segment settings, and producer timestamp rules. Retention is segment-based, and a configuration target does not prove that the entire required history is present. Monitor log start offsets and actual available history, including after storage incidents and policy changes.

## Cursor contract for recovery projection (PR 04.4)

Inject `CompletedTransactionReplayInput` and call `open(Duration timeout)` within a try-with-resources scope. Opening creates a dedicated Kafka consumer based on the configured consumer connection/security and fetch settings, with raw byte-array keys and values, explicit assignment of every discovered completed-topic partition, `enable.auto.commit=false`, no consumer group, and `auto.offset.reset=none`. Live group membership and committed offsets are independent. The configured isolation level is inherited. The cursor has no projection or Redis dependencies.

- `beginningOffsets()` and `endOffsets()` return immutable per-partition maps of the initial retained starts and current captured exclusive ends. The snapshots are per-partition broker observations, not a single transactionally consistent global instant.
- Call `readBatch()` until `isComplete()` is true. Each batch contains at most 500 Kafka `ConsumerRecord<byte[], byte[]>` values, preserving raw key and value bytes (including nulls), headers, topic, partition, offset, Kafka timestamp and timestamp type. Records maintain order within each partition. Offset gaps, including transaction control records, are permitted. An empty batch can mean temporary lack of progress; completion depends on consumer positions reaching the captured ends.
- The caller must successfully project each returned batch before reading more or treating the boundary as applied. Once drained, call `recaptureEndOffsets()` to capture a later boundary and resume at the previous ends, including partitions that were initially empty. Records beyond a boundary remain available for catch-up. Repeat until a recapture observes the same ends as the drained boundary. The optional `verifyBoundary()` method rechecks topology and retained offsets without moving the captured ends. The cursor reaching a boundary does not establish live readiness or an atomic handoff.
- The cursor checks unread log starts before polling and checks retained ranges on recapture. Detected deleted ranges, offset-out-of-range failures, metadata failures, or other read failures must abort the candidate; start a fresh cursor and candidate if recovery is retried. The completed topic must remain the same log with stable partition topology throughout recovery and handoff. A detected partition-set change requires restarting. Operator/orchestrator must prevent partition changes, topic recreation, truncation, and destructive retention changes during recovery; cached consumer metadata is not a topology fence.
- The timeout supplied at open bounds individual blocking Kafka calls (metadata, offsets, poll, position lookup and close), not total recovery time. The caller owns an overall deadline, progress checks, cancellation and closure. Cursors are single-threaded. Keep only the current batch; Kafka fetch buffers also require memory, governed by configured fetch limits and broker maximum record-batch sizes. Kafka can return a first oversized record batch to make progress.

## Approved admission and recovery policy

Issue 04.4 adopts trusted Kafka record timestamps for both live ingestion and replay,
with stable event-ID routing and the historical limitations below. The default source is
broker-assigned `LogAppendTime`. The application provisions that topic setting on new topics,
and verifies the effective setting through Kafka Admin before recovery and promotion, on a
newly observed ready generation, and every 30 seconds while serving. The service account requires
topic DescribeConfigs access. Existing topics retain their settings and must be provisioned
to match the configured source. The alternative `KAFKA_ADMISSION_TIMESTAMP_TYPE=CreateTime`
requires trusted producers that set submission timestamps and maintain synchronized clocks.
Use the same configured source across all instances and keep topic settings stable.

The durable admission time is the Kafka record timestamp at millisecond precision. Both live
ingestion and replay validate the payload, then admit event timestamps in
`[admission time - 24h, admission time)`. An event timestamp equal to the admission millisecond
is ignored, including when later processing might have made it eligible. A record ignored at
admission stays ignored during replay. A delayed consumer evaluates the original Kafka admission
time. The API's `last_updated_utc` is the latest admitted Kafka timestamp among included events.
Keep Kafka, Redis and application clocks aligned. Valid records with missing or incompatible
timestamp type or a timestamp ahead of the application clock by more than the configured
`KAFKA_ADMISSION_MAX_FUTURE_SKEW` (default 5 seconds) invalidate serving readiness, remain
retryable, and block a replay candidate. Old record timestamps can reflect legitimate delayed
consumption. Producer clock accuracy at original submission remains an operational requirement.

Previously processed data with application-clock admission can differ after rebuilding.
The approved policy accepts a new baseline reconstructed from retained compatible records.
For migration, confirm all retained records use the configured trusted source and stable
routing, invalidate the previous control generation, and rebuild. A topic source change with
mixed retained timestamp types blocks promotion; use an explicitly planned compatible source
or a new baseline topic with the required retained history. A ready generation also records its
admission type, and reads and writes reject a mismatched configured type. Historical exact
service-clock admission decisions cannot be recovered from the existing log. Durable original
admission outcomes and authoritative ordering may be added later to preserve those semantics.

Scan all retained records from the broker's beginning offsets. Kafka record timestamps can
be producer assigned and do not guarantee event-time ordering. A timestamp seek is unsafe for
the historical deduplication decisions. Reconstruct acceptance in each partition's offset order.
All deliveries of one event ID must stay in the same partition and have nondecreasing admission
timestamps. The producer must partition by event ID or otherwise guarantee stable routing;
partition topology and key routing must stay stable. The atomic writer tracks the observed partition
and latest admission timestamp for every valid delivery, including ignored records, for seven
days from the last delivery. A detected routing or order mismatch invalidates live readiness
and retains the valid source record for retry, or aborts replay. Same-partition, ordered
conflicts still follow the existing DLT contract. Cross-partition ordering is undefined.

An admitted event ID has a logical conflict/deduplication expiry 48 hours after its event
timestamp. To reconstruct historical conflict chains, the projection stores a separate history
marker with logical expiry and partition, retained physically for seven days from application.
Replay reconstructs these markers even when the original bucket and serving marker have expired.
The serving marker retains its existing 48-hour event-time expiry and the bucket retains its
24-hour plus minute-boundary expiry. Historical records whose markers and buckets have expired
affect admission decisions only.

Recovery establishes a new baseline from the available retained log. If a partition's log start
is nonzero, the first available valid record must carry an admission timestamp at least 72 hours
and one minute before recovery begins (24-hour aggregate window, minute buffer and 48-hour deduplication history); a truncated partition
with no valid admission evidence or a more recent start blocks promotion. A new partition beginning at offset
zero is sufficient evidence of its full history. This check is conservative and requires
trusted Kafka admission times. It cannot prove complete history or detect a conflict dependency
chain crossing the retention boundary. Event IDs are required to be globally unique for original
transactions; repeated conflicting reuse spanning discarded history is outside the recovery
contract. Operators must ensure the retained stream represents the required admission history,
including after destructive log changes. Use a fresh candidate if the cursor detects a changed
or deleted range or Kafka fails. The application cannot recover missing source records. An explicit fixture demonstrates that
a conflict chain crossing the retained start can reverse subsequent acceptance decisions and
change the current aggregate under the approved retained-baseline policy.

## Runtime recovery and handoff

On an ingestion-enabled instance with `KAFKA_REBUILD_ENABLED=true` (default), a scheduled recovery
attempt atomically acquires an unavailable generation if no other owner holds a live lease.
Acquisition fences live writes. The owner drains the initial captured boundary, repeatedly recaptures and drains newly observed
ends, and requires a broker observation equal to the just-drained boundary before promotion.
Continually advancing boundaries keep readiness unavailable until a stable observation or the
attempt deadline. It renews a 30-second lease every five seconds while
progressing and checks a ten-minute monotonic deadline between bounded Kafka operations and
each record. Projection submits at most 500 ordered Lua invocations in a Redis pipeline and
validates every result before reading another Kafka batch. Each invocation independently checks
lease ownership. Any missing, rejected or uncertain batch result discards the candidate. A
blocking operation can extend the check interval by its configured timeout. Redis also records
an absolute ten-minute attempt deadline at acquisition and caps renewal and promotion to it,
under the documented primary-clock assumption.
Any unsuccessful attempt abandons its candidate; the next attempt uses a fresh generation.
The HTTP endpoint returns 503 until promotion.

The promotion script consumes the live lease and records the per-partition covered exclusive
offsets with readiness. The normal consumer group retains its own offsets. A valid live record
below the covered boundary receives its replayed outcome without mutating buckets; conflicts
are recorded by offset so the live error handler still publishes the DLT if the record remains
uncommitted. Malformed records are decoded by the live listener and follow its usual DLT
contract; replay never publishes a DLT or commits live offsets. Valid records at or above the
boundary use normal atomic generation-fenced projection. Records produced during recovery
are covered by the recaptured boundary or the resumed consumer. The offset state retains the replay boundary, live applied offset per partition and conflict
outcomes for the entire serving generation, until a new lease acquisition resets it atomically.
A delayed invocation at an already applied offset returns the original conflict outcome or a
non-mutating duplicate result. This assumes ordered consumption of each assigned partition.
The persistent conflict fields grow with the number of conflicting records in a serving generation.
Missing or inconsistent offset metadata blocks ready reads and writes. Deployments with older ready control records require explicit invalidation and rebuilding
before using the new fencing and admission-mode binding.

A full retained scan can read approximately seven million records at the target average of
one million events per day. The ten-minute target requires measured end-to-end recovery capacity
including history reconstruction, Kafka decoding, Redis writes, catch-up, and deployment
partitioning/storage. Budget additional Redis space for history markers and overlapping generations.

### Recovery measurement

A local Docker Desktop run on 2026-12-31 used Kafka native 3.8.0 and Redis 8 Alpine,
one completed-topic partition, and 1,000,000 unique valid records preloaded across about
23 hours. The records used evenly spaced millisecond timestamps, ten currencies, and
0.01-unit amounts and explicitly trusted synthetic CreateTime admissions. The live listener
was stopped while preloading Kafka and recovering an empty ready Redis generation after deletion.
With the approved timestamp checks and routing markers, the recovered generation reached
captured offset 1,000,000 in 148.121 seconds. The first checked successful HTTP response with
the expected totals arrived after 150.034 seconds. The earlier measurement before the review
and policy changes was 83.091 seconds. The opt-in test runs with

```sh
mvn -B -Drebuild.measure=true -Drebuild.measure.count=1000000 -Dtest=TransactionAggregateRecoveryIntegrationTest#measuresRecoveryOfRetainedBacklog test
```

This synthetic single-day-sized workload met the ten-minute target locally. The additional
route state and per-record checks increase recovery cost and Redis capacity requirements. The seven-day
retained scan of roughly seven million records, production timestamp and amount distributions,
duplicates and conflicts at scale, and concurrent live catch-up load remain unmeasured.
