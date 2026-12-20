CREATE TABLE IF NOT EXISTS pipeline_health (
    check_name text PRIMARY KEY,
    ok boolean NOT NULL,
    checked_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
