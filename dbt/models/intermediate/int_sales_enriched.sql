-- Ventes enrichies du coût produit + règles de validité.
-- Les lignes invalides ne sont pas supprimées : elles sont marquées (quarantaine) et exclues de fct_sales.
select
    s.*,
    p.unit_cost,
    round(s.quantity * s.unit_price, 2)                              as gross_amount,
    round(s.quantity * s.unit_price * s.discount_rate, 2)            as discount_amount,
    round(s.quantity * s.unit_price * (1 - s.discount_rate), 2)      as net_amount,
    round(s.quantity * p.unit_cost, 2)                               as cost_amount,
    case
        when p.product_id is null           then 'unknown_product'
        when s.quantity is null or s.quantity <= 0 then 'invalid_quantity'
        when s.unit_price is null           then 'missing_price'
    end                                                              as dq_issue
from {{ ref('stg_pos_sales') }} s
left join {{ ref('stg_products') }} p using (product_id)
