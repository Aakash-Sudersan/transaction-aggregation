# Current Aggregate API Contract

## Request

`GET /v1/transactions/aggregate`

The endpoint has no query parameters in the first version. It returns the current rolling 24-hour aggregate.
The endpoint is public and does not require authentication. Clients can call it without credentials.

## Response

The API returns a successful response with an empty `totals` map when no qualifying transactions exist. Totals are calculated by summing integer minor units and serialized as canonical decimal strings.

The response boundaries describe the exact UTC rolling 24-hour interval, but totals are read from complete UTC minute buckets. The bucket containing `window_start_utc` can therefore include events timestamped up to one minute before the exact start. Event timestamps at or after `window_end_utc` are excluded, including entries in the bucket containing that boundary.

```json
{
  "window_start_utc": "2026-12-14T10:30:00Z",
  "window_end_utc": "2026-12-15T10:30:00Z",
  "last_updated_utc": "2026-12-15T10:29:54Z",
  "calculated_at_utc": "2026-12-15T10:30:00Z",
  "totals": {
    "EUR": "75.1",
    "USD": "123.45"
  }
}
```

## Fields

| Field | Type | Contract |
| --- | --- | --- |
| `window_start_utc` | string | UTC RFC 3339 exact rolling-window start. The full minute bucket containing this instant is included, which may include events up to one minute older. |
| `window_end_utc` | string | UTC RFC 3339 request-time boundary, exclusive. Future-dated events are not included. |
| `last_updated_utc` | string or `null` | UTC ingestion time of the newest event included in the result; `null` when no transactions qualify. |
| `calculated_at_utc` | string | UTC RFC 3339 time when this response was calculated. |
| `totals` | object | Map from uppercase ISO 4217 currency code to an exact decimal-string total in plain notation, with no exponent and unnecessary trailing zeroes removed. Accepted event amounts must be positive and exactly representable at that currency's ISO 4217 minor-unit precision. No currency conversion is performed. |

Totals are returned as canonical decimal strings to preserve precision and serialize equal values consistently for clients. Late-arriving events are reflected when they are eligible and their minute buckets are included. The endpoint is planned for a response time under 500 ms at the 95th percentile, with event visibility within 10 seconds.

Other service-failure status codes remain to be specified.
