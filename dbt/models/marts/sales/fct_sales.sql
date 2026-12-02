-- Grain : 1 ligne de vente magasin (sale_id). Lignes en quarantaine (dq_issue) exclues.
-- Le pack ne fournit ni ticket ni moyen de paiement pour le POS.
select
    sale_id,
    {{ date_key('sale_date') }}                                      as date_key,
    {{ surrogate_key('product_id') }}                                as product_key,
    {{ surrogate_key('store_id') }}                                  as store_key,
    {{ surrogate_key("coalesce(customer_id_hash, 'UNKNOWN')") }}     as customer_key,
    {{ surrogate_key("'store'") }}                                   as channel_key,
    sold_at,
    quantity,
    unit_price,
    discount_rate,
    gross_amount,
    discount_amount,
    net_amount,
    cost_amount,
    net_amount - cost_amount                                         as margin_amount
from {{ ref('int_pos_sales_checked') }}
where dq_issue is null
