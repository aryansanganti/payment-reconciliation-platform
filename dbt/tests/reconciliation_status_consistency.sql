select transaction_id
from {{ source('ledger', 'reconciliation') }}
where (status = 'matched' and (cardinality(issues) > 0 or next_check_at is not null))
   or (status = 'pending' and (cardinality(issues) > 0 or next_check_at is null))
   or (status = 'open' and cardinality(issues) = 0)
