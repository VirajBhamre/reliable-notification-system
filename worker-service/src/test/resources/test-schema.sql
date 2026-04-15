CREATE TABLE IF NOT EXISTS worker_message_idempotency (
    message_id UUID PRIMARY KEY,
    lease_until TIMESTAMP NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_worker_idempotency_lease ON worker_message_idempotency (lease_until);
