-- Aucune donnée personnelle en clair : email/téléphone/nom déjà pseudonymisés en Bronze
select
    customer_id,
    email_hash,
    phone_hash,
    try_cast(birth_year as integer)     as birth_year,
    postal_code,
    city,
    loyalty_tier,
    try_cast(created_at as date)        as customer_since,
    _ingest_date
from {{ source('bronze', 'customers') }}
where _ingest_date = (select max(_ingest_date) from {{ source('bronze', 'customers') }})
