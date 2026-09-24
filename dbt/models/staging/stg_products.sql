-- Snapshot le plus récent du référentiel (l'historique SCD2 est géré par snapshots/ si besoin)
select
    product_id,
    product_name,
    category,
    subcategory,
    brand,
    try_cast(unit_price as decimal(12, 2)) as list_price,
    try_cast(unit_cost as decimal(12, 2))  as unit_cost,
    lower(is_active) = 'true'              as is_active,
    _ingest_date
from {{ source('bronze', 'products') }}
where _ingest_date = (select max(_ingest_date) from {{ source('bronze', 'products') }})
