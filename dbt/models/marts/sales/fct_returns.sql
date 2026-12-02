-- Grain : 1 retour (return_id). Anomalies bloquantes exclues (dq_quarantine) ;
-- anomalies "warn" conservées et signalées (is_product_not_in_order, is_return_before_order), cf. ADR 0005.
select
    return_id,
    order_id,
    {{ date_key('return_date') }}                   as date_key,
    {{ date_key('order_ts') }}                      as order_date_key,
    {{ surrogate_key('product_id') }}               as product_key,
    {{ surrogate_key("coalesce(customer_id_hash, 'UNKNOWN')") }}         as customer_key,
    {{ surrogate_key('channel') }}                  as channel_key,
    channel,
    reason,
    return_ts,
    return_qty,
    return_amount,
    is_product_not_in_order,
    is_return_before_order
from {{ ref('int_returns_checked') }}
where dq_issue is null
