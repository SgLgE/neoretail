-- Membre inconnu (-1) pour les ventes anonymes : évite les FK nulles dans les faits
select
    md5(customer_id) as customer_key,
    customer_id,
    email_hash,
    loyalty_tier,
    case
        when birth_year is null then 'unknown'
        when year(current_date) - birth_year < 25 then '18-24'
        when year(current_date) - birth_year < 35 then '25-34'
        when year(current_date) - birth_year < 50 then '35-49'
        when year(current_date) - birth_year < 65 then '50-64'
        else '65+'
    end              as age_band,        -- généralisation (RGPD) plutôt que l'année exacte
    left(postal_code, 2) as department,  -- idem : département plutôt que code postal
    customer_since
from {{ ref('stg_customers') }}
union all
select md5('UNKNOWN'), 'UNKNOWN', null, 'none', 'unknown', null, null
