# Kafka Completed Transaction Event Contract

The service consumes completed transaction events from Kafka. A transaction amount is represented as a positive decimal string and is aggregated only with amounts in the same currency. Accepted values must be exactly representable at the currency's ISO 4217 minor-unit precision; redundant trailing zeroes are allowed, and values are never rounded.

The event's logical fields are defined below. The accompanying [JSON Schema](kafka-completed-transaction-event.schema.json) formalizes the JSON representation used by the current local adapter. Confirm the producer's actual serializer and schema before connecting to its topic; use an equivalent producer-compatible schema if it differs.

## Fields

| Field | Type | Contract |
| --- | --- | --- |
| `event_id` | string | Required, stable, and unique for each completed transaction in this stream. Redeliveries preserve the ID. |
| `event_timestamp` | string | Required ISO 8601 timestamp with an explicit timezone. The service normalizes it to UTC. |
| `currency` | string | Required uppercase ISO 4217 currency code. |
| `amount` | string | Required positive decimal value with no exponent notation. Parsed exactly and accepted only when it has no non-zero fractional digits beyond the currency's ISO 4217 minor-unit precision. Converted to integer minor units without rounding. |

## Processing Rules

- The topic contains completed transactions only. Refunds and reversals are out of scope.
- An event with the same ID and identical transaction content as a previously stored event is a duplicate and has no effect on the total.
- An event that reuses an ID with conflicting transaction content is invalid and is sent to the dead-letter topic.
- Malformed events or events missing required fields are sent to the dead-letter topic with the original payload and a failure reason. Valid events continue processing.
- Eligible events are stored in UTC minute buckets in Redis. Transient Redis failures are retried, and the Kafka offset is committed only after the Redis write succeeds.
- Future-dated events and events already outside the current rolling window are ignored for aggregation.
- The API excludes events with timestamps at or after its captured `window_end_utc`, including events in that minute bucket.
- The full minute bucket containing the exact rolling-window start is included by the API, so it may contribute events up to one minute older than that start.

## Example

```json
{
  "event_id": "txn-01JXYZ",
  "event_timestamp": "2026-12-15T10:30:00Z",
  "currency": "USD",
  "amount": "123.45"
}
```

The exact dead-letter envelope and retention policy remain implementation details to settle later. The JSON Schema defines the event shape; positivity and currency-code validity are enforced by the application.
