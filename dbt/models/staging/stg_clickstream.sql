-- Dédoublonnage par event_id : le consumer est at-least-once
select
    event_id,
    event_type,
    cast(event_ts as timestamptz)            as event_ts,
    cast(event_date as date)                 as event_date,
    session_id,
    customer_id_hash,
    product_id,
    device,
    page_url,
    try_cast(schema_version as integer)      as schema_version
from {{ source('bronze', 'clickstream') }}
qualify row_number() over (partition by event_id order by _ingested_at) = 1
