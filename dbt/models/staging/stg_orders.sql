-- Silver : en-têtes de commandes en ligne typés, 1 ligne par order_id.
select
    order_id,
    cast(order_ts as timestamp)                    as order_ts,
    cast(cast(order_ts as timestamp) as date)      as order_date,
    {{ forget_erased() }}                          as customer_id_hash,   -- RGPD : NULL si client effacé
    channel,                                       -- web | mobile | marketplace
    payment_method,
    status,                                        -- paid | shipped | delivered | cancelled
    nullif(promo_code, 'NONE')                     as promo_code,
    _partition_date,
    cast(_ingested_at as timestamp)                as _ingested_at
from {{ source('bronze', 'orders') }}
qualify row_number() over (partition by order_id order by _ingested_at desc) = 1
