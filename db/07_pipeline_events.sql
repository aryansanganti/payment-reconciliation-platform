CREATE TABLE IF NOT EXISTS pipeline_events (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    pipeline text NOT NULL,
    event_type text NOT NULL,
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    details jsonb NOT NULL DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS pipeline_events_time ON pipeline_events (occurred_at DESC);
