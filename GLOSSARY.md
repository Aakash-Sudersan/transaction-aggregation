# Transaction Aggregation

This context calculates rolling 24-hour totals for completed transactions, keeping amounts separate by currency.

## Language

**Completed transaction**:
A transaction that has completed and is eligible for inclusion in the aggregate.
_Avoid_: Pending transaction, attempted transaction

**Currency**:
The ISO currency in which a transaction amount is denominated.

**Currency total**:
The sum of eligible transaction amounts denominated in one **Currency** during the **Rolling 24-hour window**.
_Avoid_: Cross-currency total

**Event ID**:
The stable identifier for a completed transaction, used to recognize repeat deliveries of the same transaction.
_Avoid_: Message ID (unless referring to a Kafka message distinct from the transaction)

**Event timestamp**:
The time associated with the completed transaction, used to determine whether it belongs to the **Rolling 24-hour window**.
_Avoid_: Ingestion time

**Late-arriving transaction**:
A completed transaction received after its **Event timestamp**, but whose timestamp still falls inside the current **Rolling 24-hour window**.
_Avoid_: Late transaction (ambiguous)

**Rolling 24-hour window**:
The nominal interval from 24 hours before the API request time, inclusive, up to the request time, exclusive, measured in UTC. Reads include the whole UTC minute containing the start and apply the end boundary exactly.
