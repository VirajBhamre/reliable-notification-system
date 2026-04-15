-- Ensures idempotency table exists when Postgres was created before this table was added to docker init.sql
-- (init scripts only run on first volume creation). Safe to run on every worker startup (IF NOT EXISTS).
CREATE TABLE IF NOT EXISTS worker_message_idempotency (
    message_id UUID PRIMARY KEY,
    lease_until TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_worker_idempotency_lease ON worker_message_idempotency (lease_until);
