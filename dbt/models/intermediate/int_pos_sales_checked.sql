-- Ventes magasin enrichies (coût produit) + règles de validité.
-- dq_issue = anomalie BLOQUANTE : la ligne est conservée ici (traçabilité, dq_quarantine) mais exclue de Gold.
select
    s.*,
    p.unit_cost,
    round(s.quantity * s.unit_price, 2)                       as gross_amount,
    round(s.quantity * s.unit_price, 2) - s.net_amount        as discount_amount,
    round(s.quantity * p.unit_cost, 2)                        as cost_amount,
    c.customer_id_hash is not null                            as is_known_customer,
    case
        when s.sold_at is null                                then 'invalid_date'
        when p.product_id is null                             then 'unknown_product'
        when st.store_id is null                              then 'unknown_store'
        when s.customer_id_hash is not null and c.customer_id_hash is null then 'unknown_customer'
        when s.quantity is null or s.quantity <= 0            then 'invalid_quantity'
        when s.unit_price is null or s.net_amount is null     then 'missing_amount'
    end                                                       as dq_issue
from {{ ref('stg_pos_sales') }} s
left join {{ ref('stg_products') }} p using (product_id)
left join {{ ref('stg_stores') }} st using (store_id)
left join {{ ref('stg_customers') }} c using (customer_id_hash)
