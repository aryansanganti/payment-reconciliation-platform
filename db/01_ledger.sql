CREATE TABLE IF NOT EXISTS receipts (
    receipt_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    topic text NOT NULL,
    partition_id integer NOT NULL CHECK (partition_id >= 0),
    source_offset bigint NOT NULL CHECK (source_offset >= 0),
    raw_payload bytea,
    received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    event_id text,
    disposition text NOT NULL CHECK (disposition IN ('accepted', 'duplicate', 'quarantined')),
    reason text,
    UNIQUE (topic, partition_id, source_offset),
    CHECK ((disposition = 'quarantined') = (reason IS NOT NULL))
);

CREATE INDEX IF NOT EXISTS recent_quarantine ON receipts (received_at DESC)
    WHERE disposition = 'quarantined';

CREATE TABLE IF NOT EXISTS ledger_events (
    event_id text PRIMARY KEY,
    transaction_id text NOT NULL,
    operation_id text NOT NULL,
    kind text NOT NULL CHECK (kind IN ('capture', 'settlement', 'refund', 'refund_settlement')),
    amount_minor bigint NOT NULL CHECK (amount_minor > 0),
    currency text NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    occurred_at timestamptz NOT NULL,
    receipt_id bigint NOT NULL UNIQUE REFERENCES receipts,
    UNIQUE (kind, operation_id)
);

CREATE INDEX IF NOT EXISTS ledger_transaction ON ledger_events (transaction_id, kind);
CREATE INDEX IF NOT EXISTS ledger_event_time ON ledger_events (occurred_at, transaction_id);

CREATE TABLE IF NOT EXISTS event_ids (
    event_id text PRIMARY KEY,
    canonical_event_id text NOT NULL REFERENCES ledger_events
);
