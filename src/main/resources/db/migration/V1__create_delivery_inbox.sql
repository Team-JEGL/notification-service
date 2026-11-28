CREATE TABLE delivery_inbox (
    event_id UUID PRIMARY KEY,
    state TEXT NOT NULL DEFAULT 'READY' CHECK (state IN ('READY', 'SENDING', 'SENT')),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
