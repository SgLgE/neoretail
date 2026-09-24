-- Grain : 1 ligne de retour
select
    r.return_id,
    r.sale_id,
    cast(strftime(r.return_date, '%Y%m%d') as integer) as date_key,
    md5(r.product_id) as product_key,
    md5(r.store_id)   as store_key,
    r.reason,
    r.condition,
    r.return_qty,
    round(r.return_qty * s.unit_price * (1 - s.discount_rate), 2) as return_amount
from {{ ref('stg_returns') }} r
left join {{ ref('stg_pos_sales') }} s using (sale_id)
