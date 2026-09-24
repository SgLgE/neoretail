select
    store_id,
    store_name,
    city,
    region,
    try_cast(surface_m2 as integer) as surface_m2,
    try_cast(opened_at as date)     as opened_at
from {{ source('bronze', 'stores') }}
where _ingest_date = (select max(_ingest_date) from {{ source('bronze', 'stores') }})
