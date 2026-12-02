-- Grain : 1 commande en ligne (order_id). Base du panier moyen et du suivi des statuts.
-- has_no_lines : défaut connu du pack (warn), ces commandes ont un montant nul et sont exclues du panier moyen.
select
    order_id,
    {{ date_key('order_date') }}                    as date_key,
    {{ surrogate_key("coalesce(customer_id_hash, 'UNKNOWN')") }}         as customer_key,
    {{ surrogate_key('channel') }}                  as channel_key,
    channel,
    status,
    is_cancelled,
    payment_method,
    promo_code,
    order_ts,
    n_lines,
    has_no_lines,
    units,
    gross_amount,
    net_amount,
    cost_amount,
    net_amount - cost_amount                        as margin_amount
from {{ ref('int_orders') }}
where dq_issue is null
