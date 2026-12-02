-- Silver : retours typés, 1 ligne par return_id. Rattachés à une commande en ligne (order_id).
select
    return_id,
    cast(return_ts as timestamp)                   as return_ts,
    cast(cast(return_ts as timestamp) as date)     as return_date,
    order_id,
    product_id,
    try_cast(return_qty as integer)                as return_qty,
    reason,
    try_cast(return_amount as decimal(12, 2))      as return_amount,
    _partition_date,
    cast(_ingested_at as timestamp)                as _ingested_at
from {{ source('bronze', 'returns') }}
qualify row_number() over (partition by return_id order by _ingested_at desc) = 1
