-- Silver : événements web dédoublonnés par event_id (le consumer est at-least-once).
-- Schéma du pack : pas de page_url ; `source` = canal d'acquisition, renommé traffic_source.
select
    event_id,
    event_type,
    cast(event_ts as timestamp)                    as event_ts,
    cast(event_date as date)                       as event_date,
    session_id,
    {{ forget_erased() }}                          as customer_id_hash,   -- RGPD : NULL si client effacé
    product_id,
    device,
    source                                         as traffic_source,
    try_cast(latency_ms as integer)                as latency_ms,
    cast(_ingested_at as timestamp)                as _ingested_at
from {{ source('bronze', 'clickstream') }}
qualify row_number() over (partition by event_id order by _ingested_at) = 1
