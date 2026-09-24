-- Silver : ventes magasin typées + dédoublonnées (1 ligne par sale_id)
with src as (
    select * from {{ source('bronze', 'pos_sales') }}
),
typed as (
    select
        sale_id,
        ticket_id,
        cast(sold_at as timestamp)                    as sold_at,
        cast(cast(sold_at as timestamp) as date)      as sale_date,
        store_id,
        nullif(customer_id, '')                       as customer_id,
        product_id,
        try_cast(quantity as integer)                 as quantity,
        try_cast(unit_price as decimal(12, 2))        as unit_price,
        coalesce(try_cast(discount_rate as decimal(4, 2)), 0) as discount_rate,
        payment_method,
        'store'                                       as channel,
        _source, _ingest_date,
        cast(_ingested_at as timestamp)               as _ingested_at
    from src
),
dedup as (
    select *,
        row_number() over (partition by sale_id order by _ingested_at desc) as _rn
    from typed
)
select * exclude (_rn)
from dedup
where _rn = 1
