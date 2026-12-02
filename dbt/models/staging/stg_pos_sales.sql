-- Silver : ventes magasin typées, 1 ligne par sale_id. ~28 % de ventes anonymes (customer_id_hash NULL).
select
    sale_id,
    cast(sale_ts as timestamp)                     as sold_at,
    cast(cast(sale_ts as timestamp) as date)       as sale_date,
    store_id,
    {{ forget_erased() }}                          as customer_id_hash,   -- RGPD : NULL si client effacé
    product_id,
    try_cast(qty as integer)                       as quantity,
    try_cast(unit_price as decimal(12, 2))         as unit_price,
    coalesce(try_cast(discount_rate as decimal(4, 2)), 0) as discount_rate,
    try_cast(net_amount as decimal(12, 2))         as net_amount,
    'store'                                        as channel,
    _partition_date,
    cast(_ingested_at as timestamp)                as _ingested_at
from {{ source('bronze', 'pos_sales') }}
qualify row_number() over (partition by sale_id order by _ingested_at desc) = 1
