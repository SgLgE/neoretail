-- Silver : lignes de commande typées, 1 ligne par order_item_id.
-- net_amount vient de la source : il est calculé sur un prix plus précis que unit_price (écart <= 0,05 €).
select
    try_cast(order_item_id as bigint)              as order_item_id,
    order_id,
    product_id,
    try_cast(qty as integer)                       as quantity,
    try_cast(unit_price as decimal(12, 2))         as unit_price,
    coalesce(try_cast(discount_rate as decimal(4, 2)), 0) as discount_rate,
    try_cast(net_amount as decimal(12, 2))         as net_amount,
    _partition_date,
    cast(_ingested_at as timestamp)                as _ingested_at
from {{ source('bronze', 'order_items') }}
qualify row_number() over (partition by order_item_id order by _ingested_at desc) = 1
