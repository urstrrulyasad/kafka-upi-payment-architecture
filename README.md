# Kafka in UPI-style microservices: payment architecture lab

**Architecture Beyond Code — Ansar Shaikh**

A hands-on Java 17 / Spring Boot 3 reference architecture that models a payment workflow, ambiguous debit responses, a transactional outbox, Kafka producers and independent audit consumers. This is an educational simulation. It uses no real banking credentials, money, UPI network, or proprietary provider APIs. **120,000 TPS is a hypothetical design target, not a measured benchmark.** The local Docker lab uses one broker, one relay and one database; it is deliberately not a production payment switch.

## Architecture

```mermaid
flowchart TD
  C[Client] --> P[Payment orchestrator]
  P -->|Commit state + event atomically| D[(Payment DB + outbox)]
  P -->|Debit / credit / status| G[Mock gateway adapter]
  G --> M[(Mock provider operations)]
  D --> R[Outbox relay]
  R -->|Key = payment UUID| K[Kafka: payment.lifecycle.v1]
  K -->|audit-v1| A[Audit microservice]
  A --> S[(Append-only application audit table)]
  K -. independent group, design only .-> N[Notification]
  K -. independent group, design only .-> Q[Reconciliation]
```

Three Spring Boot processes run with different profiles: `payment`, `gateway`, `audit`. They share one PostgreSQL server with three logical schemas for convenience. In production use separate ownership, credentials and storage boundaries. The Kafka topic has six partitions for studying partitioning; real capacity is workload-dependent.

## Quickstart

Prerequisites: Docker Engine/Desktop with Compose v2, curl, Python 3 (for smoke test); internet for the initial image/dependency pull.

```bash
git clone https://github.com/urstrrulyasad/kafka-upi-payment-architecture.git
cd kafka-upi-payment-architecture
docker compose up -d --build
docker compose ps
docker compose logs -f payment audit gateway
```

Wait until all three Spring applications start. On the first run PostgreSQL initializes the schemas; Spring's Kafka admin declares the topic. Run the scripted tests:

```bash
bash scripts/smoke-test.sh
```

Or try manual requests (the UUID below is a client-generated idempotency key; use a new UUID for a new payment):

```bash
ID=48ff3620-4d87-40c8-9f8a-ef9d19fc84cb
curl -i -X POST "http://localhost:8080/payments/$ID" -H 'Content-Type: application/json' -d '{"amountPaise":500000,"loseDebitResponse":true}'
# Expected first response: HTTP 202 and DEBIT_UNKNOWN (mock committed debit then returned 504).
curl -s "http://localhost:8080/payments/$ID"
# Retry SAME id: should return existing state, not issue another debit.
curl -i -X POST "http://localhost:8080/payments/$ID" -H 'Content-Type: application/json' -d '{"amountPaise":500000}'
# Status enquiry verifies the mock debit, then orchestrator invokes credit.
curl -i -X POST "http://localhost:8080/payments/$ID/refresh"
# Expected: COMPLETED when both operations have been confirmed.
curl -s "http://localhost:8081/audit/$ID" | python3 -m json.tool
```

An audit record is eventually available; wait a few seconds after payment completion. Verify one mock debit and one mock credit:

```bash
docker compose exec postgres psql -U lab -d payments_lab -c "SELECT operation, count(*) FROM gateway.operations WHERE payment_id='$ID' GROUP BY operation"
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic payment.lifecycle.v1
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group audit-v1
```

Observe events with an independent group without disrupting the audit consumer:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic payment.lifecycle.v1 --group lab-inspector --from-beginning --property print.key=true
```

Stop the lab using `docker compose down`. The application database persists in the named volume; the demo Kafka broker does not have a named durable volume. Avoid deleting the PostgreSQL volume unless you intentionally want to erase the lab data.

## Code tour

| Class | Purpose |
|---|---|
| PaymentController / PaymentService | REST endpoints, state machine, idempotent entry, separate status enquiry |
| MockGateway | Separate HTTP provider simulator, unique debit/credit key and stored operation references |
| OutboxRelay | Polls committed outbox rows; sends to Kafka before marking sent |
| PaymentEvent | Versioned JSON event envelope, integer paise, UUID identifiers |
| AuditService | Independent consumer group, JDBC insert with unique event ID, offset committed after processing |
| PaymentStateTest | JUnit tests for allowed state transitions |
| scripts/smoke-test.sh | Full lab scenarios and assertions |

## Study material

- [Kafka fundamentals and configuration](docs/kafka-guide.md)
- [UPI-style system design and failure handling](docs/payment-architecture.md)
- [120K TPS capacity planning and operations](docs/capacity-planning.md)
- [Exercises and interview questions](docs/exercises.md)

## Important limitations

No real money moves. The mock gateway is not Juspay, Mindgate, NPCI or a bank. The sample does not implement actual UPI authentication, scheme rules, signed callbacks, actual ledger posting, fraud detection, dispute processing, reversals, settlement, production authorization, automatic recovery jobs or multi-broker HA. A locally committed gateway operation is only a simulation. The refresh operation intentionally never repeats an uncertain write; an unresolved operation needs a production-grade investigation/recovery workflow. The audit consumer blocks on failures rather than silently discarding records; a real system needs approved retry/quarantine and replay procedures. The audit store is application append-only, not tamper-proof. The demo uses a local plaintext network and local-only demo DB password. Do not deploy publicly. The Docker build runs JUnit tests, and the smoke test requires a running Docker environment; this package was source-reviewed but the Docker/Maven integration run has not yet been executed.

## References
- [Apache Kafka design: partitions and delivery semantics](https://kafka.apache.org/22/design/design/)
- [Apache Kafka 3.9 quickstart](https://kafka.apache.org/39/getting-started/quickstart/)
- [Spring Kafka listener and offset management](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/message-listener-container.html)
- [NPCI UPI FAQs](https://www.npci.org.in/what-we-do/upi/faqs)
- [Juspay UPI merchant callbacks and status checks](https://juspay.io/in/docs/upi-merchant-stack/docs/resources/handling-callbacks--status-check)

The provider reference is used for publicly documented integration concepts only; no vendor's internal architecture is asserted.
