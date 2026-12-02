-- Grain : jour x appareil x source de trafic. Entonnoir de conversion web.
-- Pourquoi pas un grain "session" : dans le pack, les sessions sont incohérentes (étalées sur des mois,
-- plusieurs clients par session). On agrège donc les événements par jour : les compteurs sont additifs.
-- n_visitors (clients distincts) n'est PAS additif entre lignes.
select
    {{ surrogate_key("event_date || '|' || device || '|' || traffic_source") }} as funnel_key,
    {{ date_key('event_date') }}                                as date_key,
    event_date,
    device,
    traffic_source,
    count(*)                                                    as n_events,
    count(distinct customer_id_hash)                            as n_visitors,
    count(*) filter (where event_type = 'page_view')            as n_page_views,
    count(*) filter (where event_type = 'search')               as n_searches,
    count(*) filter (where event_type = 'product_view')         as n_product_views,
    count(*) filter (where event_type = 'add_to_cart')          as n_add_to_cart,
    count(*) filter (where event_type = 'checkout')             as n_checkouts,
    count(*) filter (where event_type = 'purchase')             as n_purchases,
    avg(latency_ms)                                             as avg_latency_ms
from {{ ref('stg_clickstream') }}
group by all
