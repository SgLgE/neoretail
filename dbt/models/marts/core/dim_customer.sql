-- Dimension client (SCD1 : état du dernier snapshot ; SCD2 via le CDC prévu en bonus).
-- Pseudonymisée : la clé naturelle est déjà un HMAC. Membre UNKNOWN pour les ventes magasin anonymes.
select
    {{ surrogate_key('customer_id_hash') }}   as customer_key,
    customer_id_hash,
    region,                                   -- NULL possible (défaut voulu du pack, règle qualité warn)
    segment,
    signup_date,
    consent_marketing,
    is_active
from {{ ref('stg_customers') }}
union all
select {{ surrogate_key("'UNKNOWN'") }}, 'UNKNOWN', null, 'Inconnu', null, false, null
