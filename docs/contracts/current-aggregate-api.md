# Current Aggregate API Contract

## Request

`GET /v1/transactions/aggregate`

The endpoint has no query parameters in the first version. It returns the current rolling 24-hour aggregate.
The endpoint is public and does not require authentication. Clients can call it without credentials.

## Response

The API returns a successful response with an empty `totals` map when no qualifying transactions exist.
If Redis cannot serve the aggregate, the API returns `503 Service Unavailable` with the existing error fields and a machine-readable `redis_unavailable` code. Kafka replay after Redis data loss and readiness and freshness checks are tracked separately.

```json
{
  "code": "redis_unavailable",
  "message": "Aggregate data is temporarily unavailable",
  "timestamp": "2026-12-15T10:30:00Z"
}
```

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
| `window_start_utc` | string | UTC RFC 3339 nominal window start, inclusive. The read includes the entire UTC minute containing this timestamp. |
| `window_end_utc` | string | UTC RFC 3339 request-time boundary, exclusive. Future-dated events are not included. |
| `last_updated_utc` | string or `null` | UTC ingestion time of the newest event included in the result; `null` when no transactions qualify. |
| `calculated_at_utc` | string | UTC RFC 3339 calculation time, equal to `window_end_utc`. |
| `totals` | object | Map from uppercase ISO 4217 currency code to an exact decimal-string total in plain notation, with no exponent and unnecessary trailing zeroes removed. No currency conversion is performed. |

Totals are returned as canonical decimal strings to preserve precision and serialize equal values consistently for clients. Late-arriving events join the aggregate when their timestamps are eligible at ingestion. Rounding the read’s lower boundary down to the UTC minute can include stored events less than one minute older than the nominal window start. The upper boundary is exact, including subsecond precision. The endpoint is planned for a response time under 500 ms at the 95th percentile, with event visibility within 10 seconds.

Other service-failure status codes remain to be specified.
