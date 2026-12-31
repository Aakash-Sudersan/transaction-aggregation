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
- Payloads that fail deserialization, such as malformed JSON, are sent to the dead-letter topic with their original bytes and a failure reason.
- Events that deserialize successfully and are then rejected, including events with missing required fields, invalid amounts, or conflicting IDs, are sent to the dead-letter topic with the reserialized event and a failure reason. Reserialization can change the JSON representation of amounts and timestamps. Issue 03 tracks preservation of the original bytes and source offset handling when dead-letter publication fails. Valid events continue processing.
- Redis write failures reach the Kafka error handler. The current policy attempts up to three retries with a one-second fixed backoff for retryable failures, then routes exhausted failures to the dead-letter topic. Issue 02 tracks keeping the source offset retryable after a failed Redis update.
- Ingestion checks the event timestamp against the current 24-hour window before the Redis duplicate check. Events older than the window start or at or after the ingestion time are ignored.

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
