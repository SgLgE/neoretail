-- Test singulier : net_amount de la source cohérent avec qty x prix x (1 - remise).
-- Tolérance 0,05 € : le pack calcule net_amount sur un prix plus précis que unit_price (écart max observé 0,04 €).
select 'pos_sales' as source_table, sale_id as record_id
from {{ ref('stg_pos_sales') }}
where abs(quantity * unit_price * (1 - discount_rate) - net_amount) > 0.05
union all
select 'order_items', cast(order_item_id as varchar)
from {{ ref('stg_order_items') }}
where abs(quantity * unit_price * (1 - discount_rate) - net_amount) > 0.05
