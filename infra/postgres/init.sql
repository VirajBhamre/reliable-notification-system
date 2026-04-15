CREATE TABLE IF NOT EXISTS notifications (
    notification_id UUID PRIMARY KEY,
    channel VARCHAR(16) NOT NULL,
    recipient TEXT NOT NULL,
    body TEXT,
    status VARCHAR(32) NOT NULL,
    retry_count INT NOT NULL DEFAULT 0,
    failure_reason TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_notifications_status ON notifications (status);
CREATE INDEX IF NOT EXISTS idx_notifications_channel ON notifications (channel);

-- Worker idempotency: lease prevents duplicate in-flight delivery; completed rows use distant lease_until.
CREATE TABLE IF NOT EXISTS worker_message_idempotency (
    message_id UUID PRIMARY KEY,
    lease_until TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_worker_idempotency_lease ON worker_message_idempotency (lease_until);
