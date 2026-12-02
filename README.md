# NeoRetail — Plateforme data omnicanale (lakehouse)

Projet M2 Data Engineer 2025–2026. Il s'agit d'une plateforme data unifiée pour une enseigne omnicanale (magasins, e-commerce, marketplace). Elle couvre :

- l'ingestion batch et streaming ;
- le lakehouse Bronze/Silver/Gold ;
- la qualité des données et la gouvernance ;
- le modèle en étoile ;
- le forecast de demande ;
- la BI et l'observabilité.

```
Sources                  Bronze (Delta/MinIO)      Silver (dbt)          Gold (dbt, étoile)        Usages
─────────                ────────────────────      ────────────          ──────────────────        ──────
POS, cdes ┐                                                                                        Metabase (KPI)
Retours   ┼─ Airflow ──► bronze/pos_sales …   ──►  stg_* (typage,   ──►  dim_* / fct_*      ──►   Forecast ML (MLflow)
ERP, CDC  ┤  (batch)     (partition/jour,          dédoublonnage)        kpi_daily, kpi_channel   Grafana (SLO)
Référent. ┘              PII pseudonymisées)       int_* + quarantaine   forecast_demand
Clickstream ─ Kafka ──► bronze/clickstream                               ▲
             (Redpanda)  (consumer Python)                               │ Great Expectations (data contracts)
```

## Démarrage rapide

Prérequis : Docker Desktop (8 Go de RAM alloués au minimum), `make` et Python 3.11.

```bash
make env          # crée .env à partir de .env.sample (changez les mots de passe)
make pack         # décompresse le pack de données du prof dans data/pack/ (PACK_ZIP="..." si besoin)
make up           # construit et démarre la plateforme (~5 min la 1re fois)
make load-history # charge tout l'historique du pack en Bronze (une fois, rejouable sans doublon)
make backfill     # rejoue le DAG quotidien sur 2026-08-25..31 : Bronze -> Silver -> Gold -> qualité -> BI
make train        # entraîne le forecast omnicanal (MLflow :5050, gate MAPE < 15 %)
make predict      # prévisions J+1..J+7 (+ P10/P90) -> gold.forecast_demand -> Metabase
make bi-setup     # provisionne Metabase : connexion bi_reader + dashboard « NeoRetail — Pilotage »
make slo          # mesure des SLO depuis Prometheus (rapport reports/slo_<date>.md)
make predict      # prévisions J+1..J+7 publiées pour le dashboard
```

Le streaming démarre tout seul avec `make up` : le producer rejoue le clickstream du pack (1 M d'événements triés par
date, `REPLAY_RATE` évts/s, 500 par défaut, soit ~35 min) dans Redpanda, et le consumer l'écrit en Bronze. Le rejeu
reprend là où il s'était arrêté après un `make down` / `make up`. `make e2e-check` vérifie la plateforme couche par couche.

> **Linux :** mettez `AIRFLOW_UID=$(id -u)` dans `.env` pour éviter les problèmes de droits.

| Interface | URL | Identifiants |
|---|---|---|
| Airflow | http://localhost:8080 | admin / admin (voir `.env`) |
| MinIO (lakehouse) | http://localhost:9001 | voir `.env` |
| Redpanda Console (Kafka) | http://localhost:8088 | — |
| MLflow | http://localhost:5050 | — |
| Grafana (dashboard SLO, alertes) | http://localhost:3001 | admin / admin |
| Alert-sink (notifications reçues) | http://localhost:8099 | — |
| Pushgateway | http://localhost:9091 | — |
| Metabase (dashboard « NeoRetail — Pilotage ») | http://localhost:3000 | `admin@neoretail.local` / `NeoRetail-BI-2026` (créé par `make bi-setup`) |
| Grafana | http://localhost:3001 | admin / voir `.env` |
| Prometheus | http://localhost:9090 | — |
| Docs publiées (dbt docs + lineage, data docs GE, dictionnaire) | http://localhost:8082 | régénérées à chaque run du DAG, ou `make docs` |
| Métriques consumer | http://localhost:8000/metrics | — |

`make help` liste toutes les commandes.

## Organisation du dépôt

| Dossier | Contenu | Livrable |
|---|---|---|
| `infra/` | Dockerfiles, Postgres (RBAC), Prometheus (alertes), Grafana | L2, L7 |
| `src/neoretail/` | Librairie partagée : config, écriture Delta idempotente, pseudonymisation | L3 |
| `dags/` | `neoretail_batch_daily` (ingestion → dbt → qualité → BI), `neoretail_ml_daily` | L3, L5 |
| `streaming/` | Producer clickstream + consumer Kafka → Bronze (at-least-once, DLQ, métriques) | L3 |
| `dbt/` | Modèles `stg_` / `int_` (Silver) et `dim_` / `fct_` / `kpi_` (Gold), tests | L3, L4 |
| `quality/` | Data contracts YAML → suites Great Expectations + data docs | L4 |
| `ml/` | Features, entraînement (MLflow), inférence batch | L5 |
| `bi/` | Publication de Gold vers Postgres, définition des KPIs du dashboard | L6 |
| `docs/` | Architecture, ADR, SLO, dictionnaire de données, organisation d'équipe | L1, L8 |
| `scripts/` | Générateur de données synthétiques (anomalies injectées volontairement) | — |
| `tests/` | Tests unitaires (pseudonymisation, idempotence) | — |

## Environnements

On sépare dev, stage et prod, même en local :

- `NEORETAIL_ENV` et `DBT_TARGET` dans `.env` ;
- un fichier warehouse par target (`warehouse_dev.duckdb`, `warehouse_prod.duckdb`) ;
- les profils dbt `local`, `dev` et `prod`.

## Travailler sans Docker (développement rapide)

```bash
pip install -r requirements-dev.txt
export LAKE_ROOT=./.lake PACK_DIR=./tests/fixtures/pack_sample DBT_TARGET=local PYTHONPATH=src
python -m neoretail.ingest all --history            # échantillon versionné (ou PACK_DIR=data/pack/...)
python -m neoretail.ingest pos_sales 2026-08-31     # une source, un jour
cd dbt && dbt build --profiles-dir .
```

La CI (`.github/workflows/ci.yml`) exécute exactement ce parcours de bout en bout à chaque push.

## État du squelette et reste à faire

Tout ce qui suit a été testé hors Docker :

- échantillon du pack (`tests/fixtures/pack_sample`, régénéré par `make pack-sample`) ;
- ingestion idempotente vers Delta ;
- dbt build (49 modèles et tests OK) ;
- Great Expectations (9 contrats, couverture Gold de 100 %) ;
- entraînement et inférence ML ;
- parsing des DAGs Airflow.

La stack Docker complète doit encore être lancée et validée sur vos machines. Voir `docs/team_plan.md` pour la répartition et les points ouverts, dont :

- atteindre un MAPE < 15 % (la baseline actuelle est à ~18 %) ;
- l'historisation SCD2 ;
- les dashboards Metabase ;
- le dossier d'architecture PDF ;
- l'incident simulé pour la soutenance.
