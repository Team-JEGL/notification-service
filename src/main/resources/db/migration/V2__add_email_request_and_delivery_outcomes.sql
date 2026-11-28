ALTER TABLE delivery_inbox DROP CONSTRAINT delivery_inbox_state_check;
ALTER TABLE delivery_inbox ADD CHECK (state IN ('READY', 'SENDING', 'SENT', 'FAILED'));
ALTER TABLE delivery_inbox ADD COLUMN failure_reason TEXT;
ALTER TABLE delivery_inbox ADD COLUMN provider_id TEXT;
ALTER TABLE delivery_inbox ADD COLUMN next_attempt_at TIMESTAMPTZ;

CREATE TABLE email_request (
    delivery_id UUID PRIMARY KEY,
    client_id TEXT NOT NULL,
    idempotency_key UUID NOT NULL,
    request_mac BYTEA NOT NULL,
    encrypted_payload BYTEA,
    published_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (client_id, idempotency_key)
);

CREATE INDEX email_request_unpublished ON email_request (created_at, delivery_id)
    WHERE published_at IS NULL;
