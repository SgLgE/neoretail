-- Semantic layer : KPIs par jour x canal (magasin, web, mobile, marketplace), prêts pour Metabase.
-- CA = montant net hors commandes annulées. Transactions : ligne de vente en magasin (pas de ticket dans
-- le pack), commande en ligne. Retours : rattachés au canal de la commande, comptés au jour du retour.
with sales as (
    select date_key, 'store' as channel,
           sum(net_amount) as revenue, sum(margin_amount) as margin,
           sum(quantity) as units, count(*) as n_transactions
    from {{ ref('fct_sales') }}
    group by all
    union all
    select date_key, channel,
           sum(net_amount), sum(margin_amount), sum(units), count(*)
    from {{ ref('fct_orders') }}
    where not is_cancelled and not has_no_lines
    group by all
),
rets as (
    select date_key, channel, count(*) as n_returns, sum(return_amount) as returns_amount
    from {{ ref('fct_returns') }}
    group by all
),
grid as (
    select date_key, channel from sales
    union
    select date_key, channel from rets
)
select
    d.date_day,
    g.date_key,
    c.channel_key,
    g.channel,
    c.channel_group,
    coalesce(s.revenue, 0)                              as revenue,
    coalesce(s.margin, 0)                               as margin,
    s.margin / nullif(s.revenue, 0)                     as margin_rate,
    coalesce(s.units, 0)                                as units_sold,
    coalesce(s.n_transactions, 0)                       as n_transactions,
    s.revenue / nullif(s.n_transactions, 0)             as avg_basket,
    coalesce(r.n_returns, 0)                            as n_returns,
    coalesce(r.returns_amount, 0)                       as returns_amount,
    r.returns_amount / nullif(s.revenue, 0)             as return_rate
from grid g
join {{ ref('dim_date') }} d using (date_key)
join {{ ref('dim_channel') }} c using (channel)
left join sales s using (date_key, channel)
left join rets r using (date_key, channel)
