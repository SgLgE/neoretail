-- Grain : magasin x produit x jour (snapshot périodique)
select
    cast(strftime(snapshot_date, '%Y%m%d') as integer) as date_key,
    md5(store_id)    as store_key,
    md5(product_id)  as product_key,
    on_hand_qty,
    reorder_point,
    on_hand_qty = 0              as is_stockout,
    on_hand_qty <= reorder_point as is_below_reorder_point
from {{ ref('stg_inventory') }}
