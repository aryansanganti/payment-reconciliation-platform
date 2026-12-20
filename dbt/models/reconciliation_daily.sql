with anchor_events as (
    select transaction_id,
           coalesce(min(occurred_at) filter (where kind = 'capture'), min(occurred_at)) as anchor_time
    from {{ source('ledger', 'ledger_events') }}
    group by transaction_id
)
select (e.anchor_time at time zone 'UTC')::date as event_date, r.currency, r.status,
       count(*) as transactions
from anchor_events e
join {{ source('ledger', 'reconciliation') }} r using (transaction_id)
group by 1, 2, 3
