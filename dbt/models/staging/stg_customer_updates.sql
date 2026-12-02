-- Silver : CDC clients (U = mise à jour, D = suppression). Pas de clé d'événement dans la source :
-- on dédoublonne les lignes strictement identiques (rejeu de l'ingestion).
-- Défaut connu : tous les changements portent le même change_ts -> ordre ambigu si un client a plusieurs maj.
select distinct
    op,
    customer_id_hash,
    cast(change_ts as timestamp)                   as change_ts,
    new_region,
    new_segment,
    try_cast(new_consent_marketing as boolean)     as new_consent_marketing,
    _partition_date
from {{ source('bronze', 'customer_updates') }}
