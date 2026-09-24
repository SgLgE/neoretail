-- Semantic layer "léger" : KPIs quotidiens prêts pour le dashboard (1 ligne / jour)
with sales as (
    select date_key,
           sum(net_amount)            as revenue,
           sum(margin_amount)         as margin,
           count(distinct ticket_id)  as n_tickets,
           sum(quantity)              as units_sold
    from {{ ref('fct_sales') }} group by 1
),
stock as (
    select date_key, avg(case when is_stockout then 1.0 else 0 end) as stockout_rate
    from {{ ref('fct_inventory_daily') }} group by 1
),
rets as (
    select date_key, sum(return_amount) as returns_amount from {{ ref('fct_returns') }} group by 1
),
web as (
    select date_key, count(*) as sessions,
           avg(case when has_purchase then 1.0 else 0 end) as conversion_rate
    from {{ ref('fct_web_sessions') }} group by 1
)
select
    d.date_day,
    s.revenue,
    s.margin,
    s.margin / nullif(s.revenue, 0)       as margin_rate,
    s.n_tickets,
    s.revenue / nullif(s.n_tickets, 0)    as avg_basket,
    s.units_sold,
    r.returns_amount,
    st.stockout_rate,
    w.sessions,
    w.conversion_rate
from sales s
join {{ ref('dim_date') }} d using (date_key)
left join stock st using (date_key)
left join rets r using (date_key)
left join web w using (date_key)
