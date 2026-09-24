# Dictionnaire de données (Gold)

> Le détail colonne par colonne est généré par `make dbt-docs`, à partir des descriptions dans `dbt/models/**/*.yml`. Ce document résume les grains et les règles RGPD.

| Table | Type | Grain | Clés | Mesures / attributs principaux |
|---|---|---|---|---|
| `fct_sales` | Fait transactionnel | 1 ligne de vente magasin | `sale_id`, FK `date_key`, `product_key`, `store_key`, `customer_key` | quantity, gross/discount/net_amount, cost_amount, margin_amount |
| `fct_returns` | Fait transactionnel | 1 ligne de retour | `return_id` | return_qty, return_amount, reason, condition |
| `fct_inventory_daily` | Snapshot périodique | magasin × produit × jour | (`date_key`, `store_key`, `product_key`) | on_hand_qty, is_stockout, is_below_reorder_point |
| `fct_web_sessions` | Fait agrégé | 1 session web | `session_id` | n_events, has_product_view / add_to_cart / checkout / purchase |
| `dim_date` | Dimension (type 0) | 1 jour | `date_key` (AAAAMMJJ) | jour → semaine → mois → trimestre → année |
| `dim_product` | Dimension (SCD1, SCD2 prévu) | 1 produit | `product_key` = md5(product_id) | produit → sous-catégorie → catégorie, prix, coût |
| `dim_store` | Dimension (SCD1) | 1 magasin | `store_key` | ville, région, surface |
| `dim_customer` | Dimension (SCD1, SCD2 prévu) | 1 client (+ membre `UNKNOWN`) | `customer_key` | loyalty_tier, age_band, department |
| `kpi_daily` | Semantic layer | 1 jour | `date_day` | revenue, margin_rate, avg_basket, stockout_rate, conversion_rate |
| `forecast_demand` | Sortie ML | catégorie × jour prévu | (`date_day`, `category`) | predicted_units, model_uri |

## Données personnelles (RGPD)

| Donnée source | Traitement | Où |
|---|---|---|
| email, téléphone, nom | Pseudonymisation HMAC-SHA256 avec sel secret (`PSEUDO_SALT`) ; colonnes en clair supprimées | dès Bronze (`src/neoretail/ingest.py`) |
| prénom | Supprimé (minimisation : aucun usage) | Bronze |
| customer_id (clickstream) | Pseudonymisé | consumer (Bronze) |
| année de naissance, code postal | Généralisés en tranche d'âge et département | Gold (`dim_customer`) |

Le contrat `dim_customer.yml` contient la liste `forbidden_columns`, vérifiée à chaque run qualité.
