CREATE TABLE IF NOT EXISTS reconciliation_history (
    change_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    transaction_id text NOT NULL REFERENCES reconciliation (transaction_id),
    from_status text,
    to_status text NOT NULL,
    issues text[] NOT NULL,
    checked_at timestamptz NOT NULL
);

CREATE INDEX IF NOT EXISTS reconciliation_history_transaction
    ON reconciliation_history (transaction_id, change_id DESC);

CREATE OR REPLACE FUNCTION record_reconciliation_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        INSERT INTO reconciliation_history (transaction_id, to_status, issues, checked_at)
        VALUES (NEW.transaction_id, NEW.status, NEW.issues, NEW.checked_at);
    ELSIF (OLD.status, OLD.issues) IS DISTINCT FROM (NEW.status, NEW.issues) THEN
        INSERT INTO reconciliation_history (transaction_id, from_status, to_status, issues, checked_at)
        VALUES (NEW.transaction_id, OLD.status, NEW.status, NEW.issues, NEW.checked_at);
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE TRIGGER reconciliation_history_changes
    AFTER INSERT OR UPDATE ON reconciliation FOR EACH ROW EXECUTE FUNCTION record_reconciliation_change();

INSERT INTO reconciliation_history (transaction_id, to_status, issues, checked_at)
SELECT r.transaction_id, r.status, r.issues, r.checked_at FROM reconciliation r
WHERE NOT EXISTS (
    SELECT 1 FROM reconciliation_history h WHERE h.transaction_id = r.transaction_id
);
