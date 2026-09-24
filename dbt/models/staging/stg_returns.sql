with dedup as (
    select *, row_number() over (partition by return_id order by _ingested_at desc) as _rn
    from {{ source('bronze', 'returns') }}
)
select
    return_id,
    sale_id,
    product_id,
    store_id,
    cast(returned_at as timestamp)               as returned_at,
    cast(cast(returned_at as timestamp) as date) as return_date,
    try_cast(return_qty as integer)              as return_qty,
    reason,
    condition,
    _ingest_date
from dedup
where _rn = 1
