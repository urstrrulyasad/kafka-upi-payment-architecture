CREATE SCHEMA IF NOT EXISTS payment;
CREATE SCHEMA IF NOT EXISTS gateway;
CREATE SCHEMA IF NOT EXISTS audit;
CREATE TABLE IF NOT EXISTS payment.txn (
  id UUID PRIMARY KEY, amount_paise BIGINT NOT NULL CHECK(amount_paise > 0),
  state VARCHAR(40) NOT NULL, version INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS payment.outbox (
  seq BIGSERIAL PRIMARY KEY, event_id UUID NOT NULL UNIQUE,
  payment_id UUID NOT NULL REFERENCES payment.txn(id), payload TEXT NOT NULL,
  published_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS outbox_pending ON payment.outbox(seq) WHERE published_at IS NULL;
CREATE TABLE IF NOT EXISTS gateway.operations (
  payment_id UUID NOT NULL, operation VARCHAR(12) NOT NULL,
  amount_paise BIGINT NOT NULL, provider_ref UUID NOT NULL,
  PRIMARY KEY (payment_id, operation)
);
CREATE TABLE IF NOT EXISTS audit.events (
  event_id UUID PRIMARY KEY, payment_id UUID NOT NULL,
  event_type VARCHAR(40) NOT NULL, version INTEGER NOT NULL,
  payload TEXT NOT NULL, received_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
