CREATE TABLE web_notification (
    notification_id uuid PRIMARY KEY,
    user_id uuid NOT NULL,
    event_id uuid NOT NULL UNIQUE,
    stream_position bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
    category text NOT NULL CHECK (category IN ('CHALLENGE_COMPLETED', 'BADGE_AWARDED', 'LEVEL_INCREASED')),
    params jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    read_at timestamptz
);

CREATE INDEX web_notification_user_position ON web_notification (user_id, stream_position DESC);
CREATE INDEX web_notification_user_unread ON web_notification (user_id, stream_position DESC) WHERE read_at IS NULL;
