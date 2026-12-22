# Kafka in microservices: practical study guide

## 1. Start with boundaries
Use synchronous calls when the caller needs an authoritative result before continuing (authorization, debit, credit, status). Use events to notify independently deployable services of facts. Kafka decouples producers from eligible asynchronous consumers; it does not turn a failed bank API into a successful financial transaction.

## 2. Moving parts
- Broker: stores partition replicas and serves reads.
- Topic: named log for a stream of records.
- Partition: ordering and parallelism unit. Kafka orders offsets in a partition, not across partitions or independent topics.
- Key: choose payment UUID to preserve transaction lifecycle order within a topic; account-level serialization is an independent ledger concern. Hot keys reduce effective parallelism.
- Consumer group: consumers share work within a group; a separate group receives its own logical copy. Six partitions permit up to six active consumers per group in the lab; start with fewer.
- Offset: reader progress, not a payment status. Commit after durable business effects.

## 3. Producer
Lab producer uses acks=all, enable.idempotence=true and String serializers. Idempotence reduces broker retry duplicates within producer constraints; it does not prevent a relay crash after broker acknowledgement. Use a durable eventId and deduplicate downstream. In a multi-broker environment test replication factor 3 / min.insync.replicas 2, rack awareness and broker failure behavior. Tune linger.ms, batch.size, compression.type and buffers against the latency SLO; don't blindly copy settings.

## 4. Transactional outbox
```mermaid
sequenceDiagram
 participant P as Payment service
 participant D as PostgreSQL
 participant R as Outbox relay
 participant K as Kafka
 participant A as Audit
 P->>D: BEGIN; update payment state; insert outbox; COMMIT
 R->>D: Read unsent rows
 R->>K: send(paymentId, event)
 K-->>R: Broker acknowledgement
 R->>D: Mark published
 K->>A: Deliver event
 A->>A: Insert unique eventId, commit
 A-->>K: Commit consumer offset
```

A dual write (DB commit then Kafka send) can lose an event after a crash. Atomic state + outbox prevents that gap. A relay can still send twice, so at-least-once delivery and idempotency are essential. A production relay may use Debezium CDC or sharded fenced workers; maintain per-payment ordering and event versions.

## 5. Consumer reliability
For DB-backed consumers, use a uniqueness constraint on eventId and put the dedup decision plus business change in the same database transaction. Acknowledge only after commit. Retriable issues need bounded exponential backoff and appropriate partition pausing; poison records need explicit quarantine and operator review. Moving one record to a retry topic can let later lifecycle events overtake it; use version-aware processing and reconcile gaps. DLQ must never mean a payment succeeded or that mandatory audit can be forgotten.

Kafka transactions and read_committed provide stronger semantics for Kafka-to-Kafka processing, not arbitrary HTTP calls and external databases. A provider must expose compatible idempotency/status contracts.

## 6. Schema and security
Use a versioned, minimal event envelope; define compatibility strategy (Avro/Protobuf/JSON Schema and registry). Avoid PAN, PIN, OTP, secrets, raw PII or complete provider payloads. Use TLS, SASL/mTLS, least-privilege ACLs, encryption at rest, controlled retention, access logs and data lifecycle reviews. Use separate internal and customer-visible identifiers when privacy requires it.

## 7. Try it
Run the README demo. Describe the topic, inspect keys from a second group, stop audit temporarily and observe lag, then restart it. Compare payment status to audit records; eventual consistency is expected. Never attach this lab to a banking network.
