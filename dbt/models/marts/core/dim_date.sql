-- Dimension calendrier (hiérarchie jour -> semaine -> mois -> trimestre -> année)
with days as (
    select unnest(generate_series(date '2025-01-01', date '2027-12-31', interval 1 day))::date as date_day
)
select
    cast(strftime(date_day, '%Y%m%d') as integer) as date_key,
    date_day,
    isodow(date_day)                              as day_of_week,
    strftime(date_day, '%A')                      as day_name,
    isodow(date_day) in (6, 7)                    as is_weekend,
    weekofyear(date_day)                          as iso_week,
    month(date_day)                               as month,
    strftime(date_day, '%Y-%m')                   as year_month,
    quarter(date_day)                             as quarter,
    year(date_day)                                as year
from days
