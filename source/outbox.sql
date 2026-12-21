-- Apply this in the producer database. Insert each event in the same transaction
-- as the payment or settlement change that created it.
CREATE TABLE IF NOT EXISTS payment_outbox (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id text NOT NULL UNIQUE,
    transaction_id text NOT NULL,
    feed text NOT NULL CHECK (feed IN ('payments', 'settlements')),
    payload jsonb NOT NULL CHECK (jsonb_typeof(payload) = 'object'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    published_at timestamptz,
    CHECK ((payload ->> 'event_id') IS NOT DISTINCT FROM event_id),
    CHECK ((payload ->> 'transaction_id') IS NOT DISTINCT FROM transaction_id)
);

CREATE INDEX IF NOT EXISTS payment_outbox_pending ON payment_outbox (id) WHERE published_at IS NULL;

CREATE OR REPLACE FUNCTION notify_payment_outbox() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('payment_outbox', '');
    RETURN NULL;
END;
$$;

DROP TRIGGER IF EXISTS notify_payment_outbox ON payment_outbox;
CREATE TRIGGER notify_payment_outbox AFTER INSERT ON payment_outbox
    FOR EACH STATEMENT EXECUTE FUNCTION notify_payment_outbox();
