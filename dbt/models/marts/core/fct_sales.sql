-- Grain : 1 ligne de vente (sale_id). Lignes en quarantaine (dq_issue) exclues.
select
    s.sale_id,
    s.ticket_id,
    cast(strftime(s.sale_date, '%Y%m%d') as integer) as date_key,
    md5(s.product_id)                                as product_key,
    md5(s.store_id)                                  as store_key,
    md5(coalesce(s.customer_id, 'UNKNOWN'))          as customer_key,
    s.channel,
    s.payment_method,
    s.sold_at,
    s.quantity,
    s.unit_price,
    s.gross_amount,
    s.discount_amount,
    s.net_amount,
    s.cost_amount,
    s.net_amount - s.cost_amount                     as margin_amount
from {{ ref('int_sales_enriched') }} s
where s.dq_issue is null
