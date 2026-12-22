# Hands-on exercises and architecture interview prompts

1. Run the smoke test and inspect Kafka keys. Explain why paymentId is the lifecycle key and why this doesn't serialize all transactions for a bank account.
2. Stop audit with `docker compose stop audit`; submit a new normal payment using a fresh UUID; verify the payment is completed and Kafka consumer lag increases. Restart audit and verify catch-up.
3. Stop Kafka, submit a valid mock payment, and inspect `payment.outbox` rows whose published_at is null. Restart Kafka and observe the relay. Be aware this simple broker can lose data if the container is removed, rather than merely stopped.
4. Publish the same valid event twice (same eventId and payment key) in the lab and verify the audit row count stays one for that event ID. Explain why a duplicate eventId with different payload should trigger a production integrity alert.
5. Simulate a lost debit response using the README. Why is the customer-facing status pending rather than failed? What would be a safe procedure if status remains unknown?
6. Design a reconciliation consumer in a new group. Define the external authority it compares against, the event contract, database uniqueness constraint, and exception handling. Do not use a Kafka event alone as evidence of settlement.
7. Design a retry policy for read-only status APIs and contrast it with debit API retry behavior. Include a retry budget, timeouts, jitter, and provider quotas.
8. Calculate throughput with 120K payments/s, 6 events/payment, and 700-byte average payload. Derive ingress and RF=3 replicated writes. Then identify hidden costs that must be measured.
9. Compare this polling outbox with CDC. What happens when two relays publish the same payment lifecycle events out of order?
10. Design production authorization, signing and verification, audit retention and database roles. Never use the demo credentials or endpoints on public networks.
