-- Semantic layer : KPIs quotidiens du dashboard de direction (1 ligne / jour).
--   CA total et par canal, marge, panier moyen en ligne, taux de retour, conversion web.
-- Conversion web = achats / vues produit (événements). Choix lié au pack : les sessions y sont
-- incohérentes, un taux "sessions avec achat / sessions" n'aurait pas de sens.
with ch as (
    select
        date_key,
        sum(revenue)                                                as revenue,
        sum(revenue) filter (where channel = 'store')               as revenue_store,
        sum(revenue) filter (where channel = 'web')                 as revenue_web,
        sum(revenue) filter (where channel = 'mobile')              as revenue_mobile,
        sum(revenue) filter (where channel = 'marketplace')         as revenue_marketplace,
        sum(revenue) filter (where channel_group = 'digital')       as revenue_online,
        sum(margin)                                                 as margin,
        sum(units_sold)                                             as units_sold,
        sum(n_transactions) filter (where channel = 'store')        as n_store_sales,
        sum(n_transactions) filter (where channel_group = 'digital') as n_online_orders,
        sum(n_returns)                                              as n_returns,
        sum(returns_amount)                                         as returns_amount
    from {{ ref('kpi_channel_daily') }}
    group by 1
),
web as (
    select date_key,
           sum(n_product_views) as web_product_views,
           sum(n_purchases)     as web_purchases
    from {{ ref('fct_web_funnel_daily') }}
    group by 1
)
select
    d.date_day,
    ch.date_key,
    coalesce(ch.revenue, 0)                                         as revenue,
    coalesce(ch.revenue_store, 0)                                   as revenue_store,
    coalesce(ch.revenue_web, 0)                                     as revenue_web,
    coalesce(ch.revenue_mobile, 0)                                  as revenue_mobile,
    coalesce(ch.revenue_marketplace, 0)                             as revenue_marketplace,
    coalesce(ch.revenue_online, 0)                                  as revenue_online,
    coalesce(ch.margin, 0)                                          as margin,
    ch.margin / nullif(ch.revenue, 0)                               as margin_rate,
    coalesce(ch.units_sold, 0)                                      as units_sold,
    coalesce(ch.n_store_sales, 0)                                   as n_store_sales,
    coalesce(ch.n_online_orders, 0)                                 as n_online_orders,
    ch.revenue_online / nullif(ch.n_online_orders, 0)               as avg_basket_online,
    coalesce(ch.n_returns, 0)                                       as n_returns,
    coalesce(ch.returns_amount, 0)                                  as returns_amount,
    ch.returns_amount / nullif(ch.revenue_online, 0)                as return_rate,
    w.web_product_views,
    w.web_purchases,
    w.web_purchases / nullif(w.web_product_views, 0)                as conversion_rate
from ch
join {{ ref('dim_date') }} d using (date_key)
left join web w using (date_key)
