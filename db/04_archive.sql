CREATE TABLE IF NOT EXISTS archive_progress (
    destination text PRIMARY KEY,
    writer_id text NOT NULL,
    exported_through bigint NOT NULL DEFAULT 0,
    pending_through bigint,
    CHECK (pending_through IS NULL OR pending_through > exported_through)
);
