# UPI-style payment architecture: consistency over blind retries

Conceptual flow: client / TPAP → PSP or payment integration → UPI network → remitter and beneficiary banks. Actual routing, authentication, debit/credit, callbacks, settlement and operational responsibilities are governed by the relevant institution and participant contract. Juspay publishes status-check and callback guidance; provider contracts must be verified for each integration (including Mindgate). The lab is a mock, not a reproduction of either provider or NPCI infrastructure.

## Payment orchestrator and adapter
Use a consistent internal API, one adapter implementation per provider and an authoritative durable state machine. Adapter responsibilities: request/response validation; deadline and connection limits; stable transaction/operation reference; authentication and signature verification; callback dedup; status enquiry; provider-specific error mapping. Do not fail over an ambiguous debit to another provider without authoritative confirmation that no debit was posted.

```mermaid
stateDiagram-v2
  [*] --> DEBIT_REQUESTED
  DEBIT_REQUESTED --> DEBIT_UNKNOWN: timeout / uncertain
  DEBIT_REQUESTED --> DEBIT_CONFIRMED: verified reply
  DEBIT_UNKNOWN --> DEBIT_CONFIRMED: verified status
  DEBIT_CONFIRMED --> CREDIT_REQUESTED
  CREDIT_REQUESTED --> CREDIT_UNKNOWN: timeout / uncertain
  CREDIT_REQUESTED --> COMPLETED: verified credit
  CREDIT_UNKNOWN --> COMPLETED: verified status
```

Production requires additional final failure, reversal, compensation, reconciliation and dispute states with explicit permissions; the lab intentionally does not simulate those as actual financial postings.

## Example: a ₹5,000 debit completes but the response is lost
1. Persist intent DEBIT_REQUESTED with client UUID and immutable integer amount (500000 paise).
2. Gateway simulator persists payment ID + debit (unique constraint), then returns HTTP 504.
3. Persist DEBIT_UNKNOWN and outbox event. No automatic repeat debit.
4. Repeat submission returns existing state. A refresh calls status read API; validate returned ID, amount, operation and reference.
5. If confirmed, state advances to DEBIT_CONFIRMED then CREDIT_REQUESTED. Invoke mock credit using the same payment ID but operation-specific key.
6. Complete only after a verified credit result. Audit receives all committed transitions asynchronously.
7. In production, reconcile against authoritative bank records. If evidence conflicts or remains unavailable, open an exception case with deadlines; use authorized reversal procedures only.

## What happens if...
| Failure | Expected handling |
|---|---|
| DB transaction fails | State and outbox both roll back. |
| Crash after DB commit before send | Relay can resume from unsent row. |
| Crash after Kafka ack before marking published | Same eventId may arrive twice; audit insert deduplicates. |
| Consumer crash after DB commit before offset commit | Replay is harmless for the audit table. |
| Provider timeout after debit | Status enquiry; not blind retry. |
| Provider confirms debit but credit uncertain | Keep pending; investigate/reconcile using authoritative references. |
| Kafka unavailable | Outbox accumulates; bound backlog and throttle on risk policy. |
| Audit consumer unavailable | Lag increases; resume and monitor oldest unaudited transaction. |
| Out-of-order callback | Validate signature and compare state/version/provider reference; don't downgrade terminal state. |

## Audit vs reconciliation
Audit records capture the chronology and evidence of application actions: event ID, payment ID, state, version, timestamp, amount in paise and mock reference. Add redacted provider code, timing, trace ID, actor, schema version and validation outcome as production requirements. A durable event store does not itself establish tamper-evidence. Use an independently secured append-only evidence store, retention policies, immutable backup, integrity checks and security access controls. Reconciliation matches actual bank/settlement data against expected states and raises exceptions; notifications do not prove settlement.
