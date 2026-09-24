select
    cast(snapshot_date as date)        as snapshot_date,
    store_id,
    product_id,
    try_cast(on_hand_qty as integer)   as on_hand_qty,
    try_cast(reorder_point as integer) as reorder_point,
    _ingest_date
from {{ source('bronze', 'inventory') }}
qualify row_number() over (partition by snapshot_date, store_id, product_id order by _ingested_at desc) = 1
