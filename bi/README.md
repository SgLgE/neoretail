# BI — Dashboard NeoRetail (Metabase)

Connexion Metabase : PostgreSQL, hôte `postgres`, base `serving`, utilisateur `bi_reader` (lecture seule), schéma `gold`.

## KPIs (3 à 5, traçables vers Gold)

| KPI | Définition | Source Gold |
|---|---|---|
| Chiffre d'affaires et marge | `sum(net_amount)`, `margin / revenue` | `kpi_daily` ← `fct_sales` |
| Panier moyen | `revenue / nb tickets` | `kpi_daily` |
| Taux de conversion web | sessions avec `purchase` / sessions | `kpi_daily` ← `fct_web_sessions` |
| Taux de rupture | part des couples magasin × produit à stock 0 | `kpi_daily` ← `fct_inventory_daily` |
| Forecast vs réalisé | unités prévues vs vendues par catégorie | `forecast_demand` + `fct_sales` |

## Requête « forecast vs réalisé »

```sql
select f.date_day, f.category, f.predicted_units, r.units as actual_units
from gold.forecast_demand f
left join (
  select d.date_day, p.category, sum(s.quantity) as units
  from gold.fct_sales s
  join gold.dim_date d using (date_key)
  join gold.dim_product p using (product_key)
  group by 1, 2
) r using (date_day, category)
order by 1, 2;
```
