# BI — Dashboard NeoRetail (Metabase)

Connexion Metabase : PostgreSQL, hôte `postgres`, base `serving`, utilisateur `bi_reader` (lecture seule), schéma `gold`.

## KPIs (3 à 5, traçables vers Gold)

| KPI | Définition | Source Gold |
|---|---|---|
| CA et marge par canal | `sum(net_amount)` hors commandes annulées, `margin / revenue` | `kpi_channel_daily` ← `fct_sales` + `fct_orders` |
| Panier moyen en ligne | CA en ligne / nb de commandes (avec lignes, non annulées) | `kpi_daily` / `kpi_channel_daily` ← `fct_orders` |
| Taux de retour | montant retourné / CA en ligne du jour | `kpi_daily` ← `fct_returns` |
| Conversion web | événements `purchase` / événements `product_view` | `kpi_daily` ← `fct_web_funnel_daily` |
| Forecast vs réalisé | unités prévues vs vendues par catégorie | `forecast_demand` + `fct_sales` |

Le pack ne contient pas de stocks : le KPI « taux de rupture » est remplacé par le taux de retour et la
performance par canal. En magasin, le pack n'a pas de ticket : une transaction = une ligne de vente.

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
