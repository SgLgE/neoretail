-- Grain : 1 ligne de commande en ligne (order_item_id). Lignes en quarantaine exclues.
-- Les commandes annulées restent présentes (is_cancelled) : les KPI de CA les excluent.
select
    order_item_id,
    order_id,
    {{ date_key('order_date') }}                    as date_key,
    {{ surrogate_key('product_id') }}               as product_key,
    {{ surrogate_key("coalesce(customer_id_hash, 'UNKNOWN')") }}         as customer_key,
    {{ surrogate_key('channel') }}                  as channel_key,
    channel,
    status,
    is_cancelled,
    payment_method,
    promo_code,
    order_ts,
    quantity,
    unit_price,
    discount_rate,
    gross_amount,
    discount_amount,
    net_amount,
    cost_amount,
    net_amount - cost_amount                        as margin_amount
from {{ ref('int_order_lines') }}
where dq_issue is null
