#!/usr/bin/env bash
set -euo pipefail
BASE=http://localhost:8080
AUDIT=http://localhost:8081
uuid(){ python3 -c 'import uuid;print(uuid.uuid4())'; }
state(){ python3 -c 'import sys,json;print(json.load(sys.stdin)["state"])'; }
post(){ curl -fsS -X POST "$BASE/payments/$1" -H 'Content-Type: application/json' -d "$2"; }
id=$(uuid)
test "$(post "$id" '{"amountPaise":500000,"loseDebitResponse":true}' | state)" = DEBIT_UNKNOWN
test "$(post "$id" '{"amountPaise":500000}' | state)" = DEBIT_UNKNOWN
code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$BASE/payments/$id" -H 'Content-Type: application/json' -d '{"amountPaise":1}')
test "$code" = 409
test "$(curl -fsS -X POST "$BASE/payments/$id/refresh" | state)" = COMPLETED
test "$(curl -fsS -X POST "$BASE/payments/$id/refresh" | state)" = COMPLETED
count=$(docker compose exec -T postgres psql -U lab -d payments_lab -At -c "SELECT count(*) FROM gateway.operations WHERE payment_id='$id' AND operation='debit'")
test "$count" = 1
normal=$(uuid)
test "$(post "$normal" '{"amountPaise":10000}' | state)" = COMPLETED
for i in $(seq 1 40); do
  if curl -fsS "$AUDIT/audit/$id" | python3 -c 'import sys,json; rows=json.load(sys.stdin); assert [r["event_type"] for r in rows]==["DEBIT_REQUESTED","DEBIT_UNKNOWN","DEBIT_CONFIRMED","CREDIT_REQUESTED","COMPLETED"]' 2>/dev/null; then
    echo "PASS: lost response, idempotency, conflicting amount, status recovery, normal payment and audit."
    exit 0
  fi
  sleep 1
done
echo "FAIL: audit did not catch up" >&2
exit 1
