-- Retours contrôlés. Politique validée (cf. ADR 0005) :
--   BLOQUANT (dq_issue -> quarantaine, exclu de Gold) : clés invalides, quantité invalide,
--     retour sur commande annulée (~3 000 dans le pack) ;
--   WARN (conservé en Gold, signalé) : défauts connus de la source, trop massifs pour être exclus
--     sans vider le KPI taux de retour :
--       is_product_not_in_order : produit retourné absent de la commande (~99,99 %)
--       is_return_before_order  : retour daté avant la commande (~50 %)
with order_products as (
    select distinct order_id, product_id from {{ ref('stg_order_items') }}
)
select
    r.return_id,
    r.return_ts,
    r.return_date,
    r.order_id,
    r.product_id,
    r.return_qty,
    r.reason,
    r.return_amount,
    o.order_ts,
    o.customer_id_hash,
    o.channel,
    o.status                                              as order_status,
    op.order_id is null                                   as is_product_not_in_order,
    r.return_ts < o.order_ts                              as is_return_before_order,
    case
        when r.return_ts is null                          then 'invalid_date'
        when o.order_id is null                           then 'unknown_order'
        when p.product_id is null                         then 'unknown_product'
        when r.return_qty is null or r.return_qty <= 0    then 'invalid_quantity'
        when r.return_amount is null or r.return_amount < 0 then 'invalid_amount'
        when o.status = 'cancelled'                       then 'return_on_cancelled_order'
    end                                                   as dq_issue
from {{ ref('stg_returns') }} r
left join {{ ref('stg_orders') }} o using (order_id)
left join {{ ref('stg_products') }} p using (product_id)
left join order_products op on op.order_id = r.order_id and op.product_id = r.product_id
