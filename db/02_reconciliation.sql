CREATE TABLE IF NOT EXISTS reconciliation (
    transaction_id text PRIMARY KEY,
    status text NOT NULL CHECK (status IN ('matched', 'pending', 'open')),
    issues text[] NOT NULL,
    currency text,
    captured_minor bigint,
    settled_minor bigint,
    refunds integer NOT NULL,
    next_check_at timestamptz,
    checked_at timestamptz NOT NULL
);

CREATE INDEX IF NOT EXISTS reconciliation_due ON reconciliation (next_check_at)
    WHERE next_check_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS reconciliation_queue ON reconciliation (status, checked_at DESC, transaction_id);

CREATE OR REPLACE FUNCTION reconcile(ids text[], checked timestamptz, grace interval)
RETURNS void LANGUAGE sql AS $$
    WITH events AS MATERIALIZED (
        SELECT * FROM ledger_events WHERE transaction_id = ANY(ids)
    ),
    pairs AS (
        SELECT transaction_id, operation_id,
            bool_or(kind IN ('refund', 'refund_settlement')) AS is_refund,
            max(amount_minor) FILTER (WHERE kind IN ('capture', 'refund')) AS expected,
            max(amount_minor) FILTER (WHERE kind IN ('settlement', 'refund_settlement')) AS actual,
            max(currency) FILTER (WHERE kind IN ('capture', 'refund')) AS expected_currency,
            max(currency) FILTER (WHERE kind IN ('settlement', 'refund_settlement')) AS actual_currency,
            min(occurred_at) + grace AS due
        FROM events
        GROUP BY transaction_id, operation_id, kind IN ('refund', 'refund_settlement')
    ),
    checked_pairs AS (
        SELECT *, CASE
            WHEN (expected IS NULL OR actual IS NULL) AND due > checked THEN NULL
            WHEN expected IS NULL AND is_refund THEN 'orphan_refund_settlement'
            WHEN expected IS NULL THEN 'missing_capture'
            WHEN actual IS NULL AND is_refund THEN 'missing_refund_settlement'
            WHEN actual IS NULL THEN 'missing_settlement'
            WHEN expected_currency <> actual_currency AND is_refund THEN 'refund_currency_mismatch'
            WHEN expected_currency <> actual_currency THEN 'settlement_currency_mismatch'
            WHEN expected <> actual AND is_refund THEN 'refund_amount_mismatch'
            WHEN expected <> actual THEN 'settlement_amount_mismatch'
        END AS issue
        FROM pairs
    ),
    tx AS (
        SELECT transaction_id,
            coalesce(array_agg(DISTINCT issue ORDER BY issue) FILTER (WHERE issue IS NOT NULL),
                     ARRAY[]::text[]) AS issues,
            max(coalesce(expected_currency, actual_currency)) FILTER (WHERE NOT is_refund) AS currency,
            max(expected_currency) FILTER (WHERE NOT is_refund) AS capture_currency,
            max(expected) FILTER (WHERE NOT is_refund) AS captured_minor,
            max(actual) FILTER (WHERE NOT is_refund) AS settled_minor,
            count(*) FILTER (WHERE is_refund AND expected IS NOT NULL)::integer AS refunds,
            min(due) FILTER (WHERE (expected IS NULL OR actual IS NULL) AND due > checked) AS pending_due,
            min(due) FILTER (WHERE is_refund) AS refund_due
        FROM checked_pairs
        GROUP BY transaction_id
    ),
    refund_totals AS (
        SELECT tx.transaction_id,
            coalesce(sum(p.expected) FILTER (WHERE p.expected_currency = tx.capture_currency), 0) AS total,
            bool_or(p.expected_currency <> tx.capture_currency) AS wrong_currency
        FROM tx
        JOIN checked_pairs p USING (transaction_id)
        WHERE p.is_refund
        GROUP BY tx.transaction_id
    ),
    result AS (
        SELECT tx.*,
            issues || array_remove(ARRAY[
                CASE WHEN refund_due <= checked AND captured_minor IS NULL THEN 'refund_without_capture' END,
                CASE WHEN r.total > captured_minor THEN 'refund_exceeds_capture' END,
                CASE WHEN r.wrong_currency THEN 'refund_capture_currency_mismatch' END
            ], NULL) AS all_issues,
            least(pending_due, CASE WHEN captured_minor IS NULL AND refund_due > checked THEN refund_due END)
                AS next_check
        FROM tx
        LEFT JOIN refund_totals r USING (transaction_id)
    )
    INSERT INTO reconciliation (transaction_id, status, issues, currency, captured_minor, settled_minor,
                                refunds, next_check_at, checked_at)
    SELECT transaction_id,
        CASE WHEN cardinality(all_issues) > 0 THEN 'open'
             WHEN next_check IS NOT NULL THEN 'pending'
             ELSE 'matched' END,
        all_issues, currency, captured_minor, settled_minor, refunds, next_check, checked
    FROM result
    ON CONFLICT (transaction_id) DO UPDATE SET
        (status, issues, currency, captured_minor, settled_minor, refunds, next_check_at, checked_at) =
        (excluded.status, excluded.issues, excluded.currency, excluded.captured_minor, excluded.settled_minor,
         excluded.refunds, excluded.next_check_at, excluded.checked_at);
$$;
