-- Dimension magasin (SCD1).
select
    {{ surrogate_key('store_id') }} as store_key,
    store_id,
    city,
    format,          -- hyper | super | proximity | outlet
    is_active
from {{ ref('stg_stores') }}
