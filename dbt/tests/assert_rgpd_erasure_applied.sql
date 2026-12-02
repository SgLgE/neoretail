-- RGPD (art. 17) : aucun client effacé (op = 'D' du CDC) ne doit subsister en Silver ni en Gold.
-- Le test échoue (lignes retournées) si un identifiant effacé ou un attribut de client effacé réapparaît.
with erased as {{ erased_customers() }}
select 'dim_customer' as model, customer_id_hash from {{ ref('dim_customer') }} where customer_id_hash in (select * from erased)
union all
select 'stg_customers', customer_id_hash from {{ ref('stg_customers') }} where customer_id_hash in (select * from erased)
union all
select 'stg_orders', customer_id_hash from {{ ref('stg_orders') }} where customer_id_hash in (select * from erased)
union all
select 'stg_pos_sales', customer_id_hash from {{ ref('stg_pos_sales') }} where customer_id_hash in (select * from erased)
union all
select 'stg_clickstream', customer_id_hash from {{ ref('stg_clickstream') }} where customer_id_hash in (select * from erased)
union all
select 'stg_customer_updates', customer_id_hash from {{ ref('stg_customer_updates') }}
where customer_id_hash in (select * from erased)
  and (op <> 'D' or new_region is not null or new_segment is not null or new_consent_marketing is not null)
