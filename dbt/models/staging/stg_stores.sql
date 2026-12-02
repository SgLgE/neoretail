-- Silver : dernier snapshot du référentiel magasins.
with src as (
    {{ latest_snapshot('stores') }}
)
select
    store_id,
    city,
    format,
    try_cast(is_active as boolean) as is_active,
    _partition_date                as _snapshot_date
from src
qualify row_number() over (partition by store_id order by _ingested_at desc) = 1
