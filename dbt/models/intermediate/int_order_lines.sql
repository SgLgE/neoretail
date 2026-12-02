-- Lignes de commande jointes à leur en-tête et au coût produit + règles de validité (dq_issue = bloquant).
select
    i.order_item_id,
    i.order_id,
    o.order_ts,
    o.order_date,
    o.customer_id_hash,
    o.channel,
    o.payment_method,
    o.status,
    o.promo_code,
    o.status = 'cancelled'                                    as is_cancelled,
    i.product_id,
    i.quantity,
    i.unit_price,
    i.discount_rate,
    round(i.quantity * i.unit_price, 2)                       as gross_amount,
    round(i.quantity * i.unit_price, 2) - i.net_amount        as discount_amount,
    i.net_amount,
    p.unit_cost,
    round(i.quantity * p.unit_cost, 2)                        as cost_amount,
    case
        when o.order_id is null                               then 'unknown_order'
        when p.product_id is null                             then 'unknown_product'
        when o.customer_id_hash is not null and c.customer_id_hash is null then 'unknown_customer'  -- NULL = effacé
        when i.quantity is null or i.quantity <= 0            then 'invalid_quantity'
        when i.unit_price is null or i.net_amount is null     then 'missing_amount'
    end                                                       as dq_issue
from {{ ref('stg_order_items') }} i
left join {{ ref('stg_orders') }} o using (order_id)
left join {{ ref('stg_products') }} p using (product_id)
left join {{ ref('stg_customers') }} c on c.customer_id_hash = o.customer_id_hash
