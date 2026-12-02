-- Silver : dernier snapshot du référentiel clients. Aucune donnée directement identifiante
-- (customer_id pseudonymisé, email/téléphone/customer_key supprimés dès Bronze).
with src as (
    {{ latest_snapshot('customers') }}
)
select
    customer_id_hash,
    nullif(trim(region), '')                 as region,      -- ~100 NULL voulus par le pack (règle qualité)
    segment,
    try_cast(signup_date as date)            as signup_date,
    try_cast(consent_marketing as boolean)   as consent_marketing,
    try_cast(is_active as boolean)           as is_active,
    _partition_date                          as _snapshot_date
from src
where customer_id_hash not in {{ erased_customers() }}   -- RGPD : clients effacés (macro rgpd.sql)
qualify row_number() over (partition by customer_id_hash order by _ingested_at desc) = 1
