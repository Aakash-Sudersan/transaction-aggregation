# ADR-0002: Relational Event Ledger and Query-Time Aggregation

- **Status:** Superseded by [ADR-0005](0005-redis-minute-buckets.md)
- **Date:** 2026-12-15

This decision originally selected a relational event ledger, exact decimal storage, and request-time SQL aggregation. Issue 01 replaced that design with Kafka-to-Redis ingestion and UTC minute buckets. There is no production data migration or dual-write period for this repository.

The historical decision text is retained in Git history. The current storage and aggregation contract is documented in ADR-0005.
