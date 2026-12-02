-- Silver : écritures comptables ERP typées, 1 ligne par entry_id.
-- Défaut connu du pack : toutes les écritures sont datées du même jour (2025-01-01).
select
    entry_id,
    try_cast(posting_date as date)                 as posting_date,
    account_code,
    cost_center,
    document_type,
    try_cast(amount as decimal(14, 2))             as amount,
    currency,
    _partition_date,
    cast(_ingested_at as timestamp)                as _ingested_at
from {{ source('bronze', 'gl_entries') }}
qualify row_number() over (partition by entry_id order by _ingested_at desc) = 1
