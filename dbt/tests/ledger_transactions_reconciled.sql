select distinct e.transaction_id
from {{ source('ledger', 'ledger_events') }} e
left join {{ source('ledger', 'reconciliation') }} r using (transaction_id)
where r.transaction_id is null
