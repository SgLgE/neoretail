-- Quarantaine : toutes les lignes exclues de Gold pour une anomalie bloquante, avec leur motif.
-- Sert au suivi de la complétude (SLO), à l'investigation et à la reprise une fois la source corrigée.
select 'pos_sales' as source_table, sale_id as record_id, sale_date as record_date, dq_issue
from {{ ref('int_pos_sales_checked') }} where dq_issue is not null
union all
select 'order_items', cast(order_item_id as varchar), order_date, dq_issue
from {{ ref('int_order_lines') }} where dq_issue is not null
union all
select 'orders', order_id, order_date, dq_issue
from {{ ref('int_orders') }} where dq_issue is not null
union all
select 'returns', return_id, return_date, dq_issue
from {{ ref('int_returns_checked') }} where dq_issue is not null
