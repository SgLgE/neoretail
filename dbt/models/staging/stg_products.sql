-- Silver : dernier snapshot du référentiel produits, version courante uniquement.
-- Le pack fournit déjà les colonnes SCD (1 seule version par produit aujourd'hui).
with src as (
    {{ latest_snapshot('products') }}
)
select
    product_id,
    sku,
    category,
    subcategory,
    brand,
    try_cast(unit_cost as decimal(12, 2))    as unit_cost,
    try_cast(list_price as decimal(12, 2))   as list_price,
    try_cast(vat_rate as decimal(5, 4))      as vat_rate,
    try_cast(is_active as boolean)           as is_active,
    try_cast(effective_from as date)         as effective_from,
    try_cast(effective_to as date)           as effective_to,
    _partition_date                          as _snapshot_date
from src
where coalesce(try_cast(is_current as boolean), true)
qualify row_number() over (partition by product_id order by try_cast(effective_from as date) desc, _ingested_at desc) = 1
