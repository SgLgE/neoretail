-- Dimension produit (SCD1). Hiérarchie produit -> sous-catégorie -> catégorie.
select
    {{ surrogate_key('product_id') }} as product_key,
    product_id,
    sku,
    brand,
    subcategory,
    category,
    list_price,
    unit_cost,
    vat_rate,
    is_active
from {{ ref('stg_products') }}
