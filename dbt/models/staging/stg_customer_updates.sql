-- Silver : CDC clients (U = mise à jour, D = suppression). Pas de clé d'événement dans la source :
-- on dédoublonne les lignes strictement identiques (rejeu de l'ingestion).
-- Défaut connu : tous les changements portent le même change_ts -> ordre ambigu si un client a plusieurs maj.
-- RGPD : pour un client effacé, seule la trace de suppression est gardée (op = 'D', sans attributs) ;
-- ses mises à jour (op = 'U') sont retirées.
select distinct
    op,
    customer_id_hash,
    cast(change_ts as timestamp)                   as change_ts,
    case when op = 'D' then null else new_region end                                  as new_region,
    case when op = 'D' then null else new_segment end                                 as new_segment,
    case when op = 'D' then null else try_cast(new_consent_marketing as boolean) end  as new_consent_marketing,
    _partition_date
from {{ source('bronze', 'customer_updates') }}
where op = 'D' or customer_id_hash not in {{ erased_customers() }}
