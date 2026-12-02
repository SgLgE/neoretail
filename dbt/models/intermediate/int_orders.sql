-- Commandes (grain en-tête) avec leurs lignes valides agrégées.
-- Défaut connu du pack (warn, non bloquant) : ~67 700 commandes sans aucune ligne, dont ~55 500 "delivered".
-- Elles restent visibles (has_no_lines) mais n'ont ni montant ni panier.
with lines as (
    select order_id,
           count(*)             as n_lines,
           sum(quantity)        as units,
           sum(gross_amount)    as gross_amount,
           sum(net_amount)      as net_amount,
           sum(cost_amount)     as cost_amount
    from {{ ref('int_order_lines') }}
    where dq_issue is null
    group by 1
)
select
    o.order_id,
    o.order_ts,
    o.order_date,
    o.customer_id_hash,
    o.channel,
    o.payment_method,
    o.status,
    o.promo_code,
    o.status = 'cancelled'                    as is_cancelled,
    coalesce(l.n_lines, 0)                    as n_lines,
    l.order_id is null                        as has_no_lines,
    coalesce(l.units, 0)                      as units,
    coalesce(l.gross_amount, 0)               as gross_amount,
    coalesce(l.net_amount, 0)                 as net_amount,
    coalesce(l.cost_amount, 0)                as cost_amount,
    case
        when o.order_ts is null               then 'invalid_date'
        -- client NULL = client effacé (RGPD) : commande valide, rattachée au membre UNKNOWN en Gold
        when o.customer_id_hash is not null and c.customer_id_hash is null then 'unknown_customer'
    end                                       as dq_issue
from {{ ref('stg_orders') }} o
left join lines l using (order_id)
left join {{ ref('stg_customers') }} c using (customer_id_hash)
