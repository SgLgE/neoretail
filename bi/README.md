# BI — Dashboard « NeoRetail — Pilotage » (Metabase)

**Provisionné par code** (`bi/setup_metabase.py`, `make bi-setup`, idempotent) : compte admin, connexion à la base
`serving` avec l'utilisateur **`bi_reader`** (lecture seule : SELECT sur le schéma `gold` uniquement), collection
« NeoRetail », 11 questions SQL natives et le dashboard. Reproductible après `make clean` :

```bash
make up && make load-history && make backfill && make train && make predict && make bi-setup
```

- URL : http://localhost:3000 (le script affiche l'URL du dashboard) — compte `admin@neoretail.local` /
  `NeoRetail-BI-2026` (surcharge : `MB_ADMIN_EMAIL`, `MB_ADMIN_PASSWORD`).
- La base applicative de Metabase est persistée (volume `metabase-data`) : `make down` / `make up` gardent le
  dashboard ; `make clean` l'efface → relancer `make bi-setup`.
- Les SQL sont versionnés dans le script : toute évolution du dashboard passe par une PR (ADR 0008).

## Contenu du dashboard

| Bloc | Questions | Source Gold (serving) |
|---|---|---|
| Bandeau (30 derniers jours de données) | CA, panier moyen en ligne, taux de retour en ligne, conversion web, MAPE du dernier backtest | `kpi_daily`, `kpi_channel_daily`, `forecast_demand` |
| 1. CA par canal | aire empilée mensuelle magasin / web / mobile / marketplace | `kpi_channel_daily` |
| 2. Panier moyen par canal | courbes mensuelles par canal | `kpi_channel_daily` |
| 3. Taux de retour | courbes mensuelles par canal en ligne | `kpi_channel_daily` |
| 4. Conversion web | hebdomadaire + par appareil | `kpi_daily`, `fct_web_funnel_daily` |
| 5. Prévision vs réel | unités / jour tous canaux : réel, prévision P50, bornes P10 et P90 (prévision la plus récente émise avant chaque jour ; après le 31/08 : prévision seule) | `forecast_demand`, `fct_sales`, `fct_order_lines` |

## Définitions des KPI (traçables vers Gold)

| KPI | Définition | Source Gold |
|---|---|---|
| CA et marge par canal | `sum(net_amount)` hors commandes annulées, `margin / revenue` | `kpi_channel_daily` ← `fct_sales` + `fct_orders` |
| Panier moyen en ligne | CA en ligne / nb de commandes (avec lignes, non annulées) | `kpi_daily` / `kpi_channel_daily` ← `fct_orders` |
| Taux de retour | montant retourné / CA en ligne du jour | `kpi_daily` ← `fct_returns` |
| Conversion web | événements `purchase` / événements `product_view` | `kpi_daily` ← `fct_web_funnel_daily` |
| Forecast vs réalisé | unités prévues vs vendues par catégorie | `forecast_demand` + `fct_sales` |

Le pack ne contient pas de stocks : le KPI « taux de rupture » est remplacé par le taux de retour et la
performance par canal. En magasin, le pack n'a pas de ticket : une transaction = une ligne de vente.
