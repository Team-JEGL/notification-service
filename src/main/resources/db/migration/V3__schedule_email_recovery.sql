ALTER TABLE email_request ADD COLUMN expires_at TIMESTAMPTZ;
ALTER TABLE delivery_inbox ADD COLUMN recovery_reason TEXT;
ALTER TABLE delivery_inbox ADD COLUMN recovery_attempts INTEGER NOT NULL DEFAULT 0;
