# Kafka Completed Transaction Event Contract

The service consumes completed transaction events from Kafka. A transaction amount is represented as a positive decimal string and is aggregated only with amounts in the same currency.

The event's logical fields are defined below. The accompanying [JSON Schema](kafka-completed-transaction-event.schema.json) formalizes the JSON representation used by the current local adapter. Confirm the producer's actual serializer and schema before connecting to its topic; use an equivalent producer-compatible schema if it differs.

## Fields

| Field | Type | Contract |
| --- | --- | --- |
| `event_id` | string | Required, stable, and unique for each completed transaction in this stream. Redeliveries preserve the ID. |
| `event_timestamp` | string | Required ISO 8601 timestamp with an explicit timezone. The service normalizes it to UTC. |
| `currency` | string | Required uppercase ISO 4217 currency code with a defined minor-unit precision. |
| `amount` | string | Required positive decimal value with no exponent notation. The amount must be exactly representable in the currency's minor units. Redundant trailing zeroes are accepted. |

For example, `123.000` JPY, `123.4500` USD, and `123.456` KWD are accepted. `123.01` JPY, `123.451` USD, and `123.4561` KWD exceed the respective currency precisions and are invalid. The service converts accepted amounts to integer minor units without rounding.

## Processing Rules

- The topic contains completed transactions only. Refunds and reversals are out of scope.
- For 48 hours from the original event timestamp, rounded up to a millisecond, Redis retains the event ID. An eligible delivery with the same ID, UTC timestamp, currency, and amount in minor units is a duplicate and leaves the total, ingestion timestamp, and marker expiry unchanged. Equivalent timezone offsets and redundant amount zeroes compare equal.
- While the event ID is retained, an eligible delivery that reuses it with different transaction content is sent to the dead-letter topic, including after the original aggregate bucket expires.
- Malformed JSON, incomplete or invalid events, and conflicting event IDs are sent to the dead-letter topic with the original Kafka record value bytes, including decimal strings, timezone offsets, whitespace, and additional fields. Null Kafka values (tombstones) are invalid and retain their null value in the dead-letter record. Empty values and JSON null are also invalid. The dead-letter record preserves the key and includes the source topic, partition, offset and failure reason in Kafka headers. The source offset is committed only after the producer confirms publication with acknowledgements from all in-sync replicas. Failed or unconfirmed publication leaves the source record retryable with a one-second backoff until recovery succeeds. Later records on the same partition wait for recovery. Dead-letter delivery is at least once: an uncertain broker acknowledgement or a failure before the source offset commits can cause repeated dead-letter records.
- Redis write failures, including writes with an uncertain result, are retried with a one-second fixed backoff and no retry limit. Kafka offsets remain uncommitted for failed records. Other retryable failures retain the three-retry policy and go to the dead-letter topic if exhausted.
- The approved Issue 04.4 replay policy uses the trusted Kafka record timestamp as its durable admission time. Events older than the preceding 24 hours or at or after admission time are ignored. All deliveries of an event ID must use stable partition routing and nondecreasing trusted admission timestamps. A detected partition or admission-order violation makes the aggregate unavailable and leaves the incompatible valid record retryable. Recovery uses the retained-log policy in the replay contract.

## Example

```json
{
  "event_id": "txn-01JXYZ",
  "event_timestamp": "2026-12-15T10:30:00Z",
  "currency": "USD",
  "amount": "123.45"
}
```

The exact dead-letter envelope and retention policy remain implementation details to settle later. The JSON Schema defines the event shape. The application validates positivity, currency-code validity, and currency-specific precision.

See [completed transaction retention and replay input](kafka-replay-input.md) for topic provisioning and recovery cursor behavior.
