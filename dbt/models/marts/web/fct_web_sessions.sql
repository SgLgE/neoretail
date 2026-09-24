-- Grain : 1 session web. Base du KPI taux de conversion.
select
    session_id,
    cast(strftime(min(event_date), '%Y%m%d') as integer)         as date_key,
    any_value(device)                                            as device,
    max(customer_id_hash)                                        as customer_id_hash,
    min(event_ts)                                                as session_start,
    max(event_ts)                                                as session_end,
    count(*)                                                     as n_events,
    bool_or(event_type = 'product_view')                         as has_product_view,
    bool_or(event_type = 'add_to_cart')                          as has_add_to_cart,
    bool_or(event_type = 'checkout')                             as has_checkout,
    bool_or(event_type = 'purchase')                             as has_purchase
from {{ ref('stg_clickstream') }}
group by session_id
