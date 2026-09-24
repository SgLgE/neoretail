select
    md5(store_id) as store_key,
    store_id, store_name, city, region, surface_m2, opened_at
from {{ ref('stg_stores') }}
