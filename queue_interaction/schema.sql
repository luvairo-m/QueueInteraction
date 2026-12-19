CREATE TABLE IF NOT EXISTS outbox (
    id uuid PRIMARY KEY,
    job_id uuid NOT NULL,
    event_type text NOT NULL,
    destination text NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    published_at timestamptz
);

CREATE INDEX IF NOT EXISTS pending_events ON outbox (created_at) WHERE published_at IS NULL;

CREATE TABLE IF NOT EXISTS processed (
    consumer text NOT NULL,
    event_id uuid NOT NULL,
    job_id uuid NOT NULL,
    event_type text NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT clock_timestamp(),

    PRIMARY KEY (consumer, event_id)
);
