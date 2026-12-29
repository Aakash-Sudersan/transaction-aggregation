# ADR-0004: Public Unauthenticated Aggregate API

- **Status:** Accepted
- **Date:** 2026-12-15

## Context

The transaction aggregate endpoint is intended for public use. Any caller can request the currency-wise totals for the current rolling 24-hour window.

## Decision

- Expose `GET /v1/transactions/aggregate` without requiring authentication or credentials.
- Treat public access as part of the API contract and deployment plan; authentication is not a missing implementation prerequisite.
- Consider deployment-level traffic controls, such as rate limiting, separately if public traffic requires them.

## Consequences

- The endpoint must not depend on caller identity or authorization claims.
- Operational capacity and public traffic protection remain deployment concerns to evaluate as usage becomes known.
