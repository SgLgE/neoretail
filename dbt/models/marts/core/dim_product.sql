select
    md5(product_id)  as product_key,
    product_id,
    product_name,
    brand,
    subcategory,
    category,         -- hiérarchie produit -> sous-catégorie -> catégorie
    list_price,
    unit_cost,
    is_active
from {{ ref('stg_products') }}
