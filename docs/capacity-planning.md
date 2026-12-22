# Designing for 120,000 TPS (hypothetical)

Do not confuse the aggregate UPI network, individual participant TPS, HTTP interactions per second, Kafka event throughput and completed payments. Define the boundary and test it. This teaching lab has not been load-tested.

## Workload assumptions
| Metric | Calculation | Result |
|---|---|---:|
| Peak accepted payments | target | 120,000/s |
| Average HTTP interactions | assumed 8 per payment | 960,000/s aggregate |
| Average lifecycle/fan-out events | assumed 10 per payment | 1,200,000 events/s |
| Raw producer ingress | 1,200,000 × 1,000 bytes | 1.2 GB/s |
| Replicated writes (RF=3) | 1.2 × 3 | 3.6 GB/s aggregate |
| Three full-stream consumers | 1.2 × 3 | 3.6 GB/s uncompressed egress |
| One hour raw ingress | 1.2 × 3600 | 4.32 TB |

Decimal GB/TB, illustrative uncompressed payload only. Does not include record headers, network protocols, retries, replication network, indexes, retention overhead, compression, jitter, or peaks above stated target. The lab emits fewer than ten events on a successful flow.

## Derive partition count, then benchmark
If a benchmark shows one partition can sustain 10,000 events/s at your target p99 latency and payload, then 1.2M/10K = 120 partitions before headroom. At 70% target utilization, ceil(120/0.7) = 172 partitions (illustrative). Consumer DB write bottlenecks can require different partition counts. Avoid creating huge partition counts without measuring leader election, broker memory and rebalance costs. Choose sharding and key distributions based on representative production traffic; maintain payment affinity across state events. Partition increases can remap keys; plan a migration rather than assume ordering survives.

## In-flight API calls
Little's law: at 120K payments/s and assumed 250 ms mean end-to-end latency, ~30K in-flight payments. A service handling 200K requests/s at 50 ms mean needs ~10K concurrent requests before headroom. Pool sizing, HTTP/2 streams, provider quotas, CPU, network and database locks matter. Apply per-provider bulkheads, bounded queues, deadlines, rejection policies and backpressure. Asynchronous I/O improves resource use but does not increase a bank's own capacity.

## Production design and validation
- Multi-broker multi-zone Kafka, RF=3 and min ISR 2 as starting assumptions; test quorum failures.
- Sharded payment DB and event publication (CDC or partitioned outbox); isolate ledger, audit and reconciliation storage.
- Define throughput, p95/p99 latency, success rate, duplicate financial effects (zero in test), timeout resolution lag, event durability, RPO/RTO and audit completeness SLOs.
- Measure per-partition skew, producer ack/queue latency, under-replication, consumer lag/time lag, DB latency, outbox oldest pending age, status enquiries, circuit state and unresolved-payment counts.
- Run tiered load (baseline, peak, burst, soak), concurrent idempotency tests, gateway timeout injection, broker failover, DB failover, consumer replay and reconciliation.
- Reconcile counts: accepted IDs, ledger postings, completion states and auditable event versions; identify ambiguity separately from failed/successful outcomes.
