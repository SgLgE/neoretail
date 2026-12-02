# NeoRetail — Plateforme data omnicanale (lakehouse)

Projet M2 Data Engineer 2025–2026. Plateforme data unifiée pour une enseigne omnicanale (magasins, site web,
application mobile, marketplace) :

- ingestion batch (Airflow) et streaming (Kafka) ;
- lakehouse Bronze / Silver / Gold (Delta Lake sur MinIO, dbt + DuckDB) ;
- qualité et gouvernance : data contracts, Great Expectations, quarantaine, RGPD ;
- modèle en étoile et KPI ;
- forecast de demande (MLflow) ;
- BI (Metabase) et observabilité (Prometheus, Grafana, alertes).

> La base de code a été initiée avec l'aide d'une IA (Claude), puis relue, testée et complétée par l'équipe.

```
Sources (pack du prof)   Bronze (Delta/MinIO)      Silver (dbt)          Gold (dbt, étoile)        Usages
──────────────────────   ────────────────────      ────────────          ──────────────────        ──────
POS, commandes ┐                                                                                    Metabase (KPI)
Retours        ┼ Airflow ► bronze/pos_sales …  ──► stg_* (typage,   ──►  dim_* / fct_*       ──►   Forecast (MLflow)
ERP, CDC       ┤ (batch)   (partition/jour,        dédoublonnage)        kpi_daily, kpi_channel    Grafana (SLO)
Référentiels   ┘           PII pseudonymisées)     int_* + quarantaine   forecast_demand
Clickstream ── Kafka ────► bronze/clickstream                            ▲
               (Redpanda)  (consumer Python)                             │ Great Expectations (data contracts)
```

## Démarrage rapide (coéquipier qui clone le projet)

### 1. Prérequis

| Outil | Version / réglage | Vérifier |
|---|---|---|
| Docker Desktop | **10 Go de RAM** alloués (Settings > Resources), ~15 Go de disque libre | `docker info \| grep Memory` |
| `make`, `git`, `unzip` | fournis par macOS (Xcode CLT) / Linux | `make -v` |
| Python ≥ 3.11 | seulement pour `make lint` / `make test` / dev hors Docker : env conda `ds` (ou venv) avec `pip install -r requirements-dev.txt` | `python --version` |

`make demo` n'a besoin que de Docker, `make` et du `python3` du système (aucune dépendance Python sur l'hôte).

### 2. Le pack de données du prof (hors Git, ~90 Mo)

Le zip `neoretail bigdata pack M2-20261202.zip` n'est **pas** dans le dépôt (`data/` est ignoré par Git).
Deux options :

- le laisser dans `~/Downloads/` : `make demo` le décompresse tout seul dans `data/pack/` ;
- ou le décompresser soi-même : `make pack PACK_ZIP="/chemin/vers/le/zip"` → `data/pack/neoretail_bigdata_pack/`.

### 3. Tout lancer en une commande

```bash
git clone git@github.com:SgLgE/neoretail.git && cd neoretail
make demo
```

`make demo` (`scripts/demo.sh`) enchaîne et **chronomètre** chaque étape, puis affiche les URL :

| # | Étape | Commande équivalente | Durée mesurée* |
|---|---|---|---|
| 1 | Prérequis : Docker, `.env` (créé depuis `.env.sample`), pack | `make env`, `make pack` | 1 s |
| 2 | Construction et démarrage des 16 services | `make up` | 14 s |
| 3 | Attente des services (bucket MinIO, DAG Airflow) | — | 3 s |
| 4 | Chargement historique du pack → Bronze (3,37 M lignes) | `make load-history` | 11 s |
| 5 | Rejeu du clickstream via Kafka (1 M évts à 2 000/s) jusqu'au lag 0 | automatique (service `producer`) | 8 min 18 |
| 6 | Batch quotidien du 25 au 31/08 : ingestion → dbt → qualité → publication | `make backfill` | 8 min 35 |
| 7 | Entraînement du forecast (MLflow) | `make train` | 10 s |
| 8 | Prévisions J+1..J+7 | `make predict` | 3 s |
| 9 | Dashboard Metabase | `make bi-setup` | 39 s |
| 10 | Vérification de bout en bout | `make e2e-check` | 4 s |
| | **Total** | | **18 min 18** |

\* Mesuré le 2026-12-02 après `make clean` (volumes effacés), sur un MacBook Apple Silicon 24 Go (10 Go pour Docker),
images Docker déjà présentes. **Sur un clone neuf, compter en plus le téléchargement et la construction des images
à l'étape 2 (de l'ordre de 5 à 15 min selon la connexion, non chronométré)** : prévoir ~30 min la première fois.
Le temps est dominé par le rejeu du clickstream (1 M évts à `REPLAY_RATE=2000`/s) et les 7 runs du batch (~1 min 15
chacun). Durées écrites dans `reports/demo_timings.md` à chaque exécution.

- **Repartir de zéro** : `make clean && make demo` (`make clean` efface TOUS les volumes : lakehouse, Kafka, bases).
- **En cas d'échec** : chaque étape est idempotente, il suffit de relancer `make demo`.
- **Mac** : `make demo` empêche la mise en veille (`caffeinate`) ; sinon Docker gèle et le batch se fige.
- **Linux** : mettre `AIRFLOW_UID=$(id -u)` dans `.env`.
- **Arrêter / relancer** : `make down` puis `make up` (les données et le dashboard sont conservés).

### 4. URL et identifiants (valeurs de démo de `.env.sample`)

| Interface | URL | Identifiants |
|---|---|---|
| **Metabase** — dashboard « NeoRetail — Pilotage » | http://localhost:3000 (URL exacte affichée par `make bi-setup`) | `admin@neoretail.local` / `NeoRetail-BI-2026` |
| **Grafana** — « NeoRetail — SLO & alerting » (page d'accueil) | http://localhost:3001 | `admin` / `admin` (`GRAFANA_ADMIN_PASSWORD`) |
| **Airflow** — DAG `neoretail_batch_daily`, `neoretail_ml_daily` | http://localhost:8080 | `admin` / `admin` (`AIRFLOW_ADMIN_*`) |
| **Docs** — lineage dbt, data docs GE, dictionnaire, ADR, runbook | http://localhost:8082 | — |
| MLflow — runs et registry du forecast | http://localhost:5050 | — |
| Redpanda Console — topics Kafka, lag | http://localhost:8088 | — |
| MinIO — lakehouse Delta | http://localhost:9001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` de `.env` |
| Alertes reçues (alerting simulé) | http://localhost:8099 | — |
| Prometheus / Pushgateway | http://localhost:9090 / http://localhost:9091 | — |
| Métriques du consumer | http://localhost:8000/metrics | — |

Hors démo, changer les mots de passe dans `.env` (jamais commité). `make help` liste toutes les commandes.

## Démo soutenance

Script détaillé, durées et points à commenter : [`docs/incident_runbook.md`](docs/incident_runbook.md).

**Avant de commencer** : `make ps` (15 services en cours ; `producer` est arrêté une fois le rejeu fini, c'est normal), `make e2e-check` (RÉSULTAT : OK), puis ouvrir Metabase, Grafana
(accueil SLO + page Alerting), Airflow, http://localhost:8099 et, dans un terminal dédié,
`docker compose logs -f alert-sink`.

**Parcours nominal (~5 min)** : dashboard Metabase (5 KPI) → lineage dbt et data docs (:8082) → DAG Airflow et
backfill → MLflow (MAPE 4,8 % vs naïf 6,9 %, gate de promotion) → Grafana (SLO).

### Incident A — panne du consumer streaming pendant un pic de trafic (~4 min)

```bash
make incident-stream      # consumer arrêté + rafale de 60 000 messages renvoyés par le producteur
# ~1 min 30 : Grafana notifie ClickstreamConsumerDown (critical) -> visible dans alert-sink / :8099
make recover-stream       # redémarrage : reprise au dernier offset commité, lag 60 000 -> 0 en ~20 s
make e2e-check            # aucune perte (Bronze + DLQ >= 1 000 000), doublons at-least-once absorbés en Silver
```

À montrer : le lag dans Redpanda Console (:8088), la disponibilité et le budget d'erreur dans Grafana, l'alerte
FIRING puis RESOLVED.

### Incident B — livraison quotidienne corrompue (~3 min)

```bash
make incident-batch       # 30 % des ventes du 31/08 référencent un magasin inconnu -> quarantaine
                          # quality_checks KO (complétude du jour 69 %), Gold NON publié : Metabase garde la veille
# ~40 s : Grafana notifie CompletenessBelowTarget + QualityBlockingRulesFailed (critical)
make recover-batch        # DAG du jour rejoué : ré-ingestion idempotente depuis la source saine (15/15 tâches)
make e2e-check            # 500 000 ventes exactement : aucun doublon après reprise
```

À montrer : la tâche `quality_checks` en échec dans Airflow, le rapport `quality/reports/quality_2026-08-31.json`,
les data docs, la quarantaine (`unknown_store 257`), puis les alertes RESOLVED.

**Après la démo** : les incidents laissent des traces voulues (doublons dédoublonnés en Silver, budget d'erreur
consommé). Pour une machine propre : `make clean && make demo`.

## Commandes utiles

| Commande | Rôle |
|---|---|
| `make demo` | tout installer et lancer (voir ci-dessus) |
| `make up` / `make down` / `make clean` | démarrer / arrêter (garde les données) / tout effacer |
| `make ps`, `make logs s=consumer` | état des conteneurs, logs d'un service |
| `make load-history`, `make backfill START=… END=…` | historique du pack, rejeu du DAG quotidien |
| `make train`, `make predict AS_OF=…` | forecast (MLflow), prévisions |
| `make quality`, `make docs`, `make dictionary` | qualité GE, portail de docs, dictionnaire de données |
| `make bi-setup` | (re)provisionner le dashboard Metabase (idempotent) |
| `make slo WINDOW=1h` | mesurer les SLO depuis Prometheus |
| `make e2e-check` | vérification de bout en bout |
| `make dossier` | PDF du dossier d'architecture (L1) et du post-mortem → `docs/dossier/` (Docker seul requis) |
| `make lint`, `make test` | ruff, pytest (env Python avec `requirements-dev.txt`) |

## Organisation du dépôt

| Dossier | Contenu | Livrable |
|---|---|---|
| `infra/` | Dockerfiles, Postgres (RBAC), Prometheus (SLI), Grafana (dashboards, alertes), alert-sink, portail de docs | L2, L7 |
| `src/neoretail/` | Librairie partagée : config, ingestion du pack, écriture Delta idempotente, pseudonymisation, métriques | L3 |
| `dags/` | `neoretail_batch_daily` (ingestion → dbt → qualité → publication → docs), `neoretail_ml_daily` | L3, L5 |
| `streaming/` | Rejeu du clickstream du pack → Kafka → consumer → Bronze (at-least-once, DLQ, métriques) | L3 |
| `dbt/` | Silver `stg_` / `int_` + quarantaine, Gold `dim_` / `fct_` / `kpi_`, tests | L3, L4 |
| `quality/` | Data contracts YAML → suites Great Expectations (bloquantes / warn), complétude, fraîcheur | L4 |
| `ml/` | Forecast omnicanal : features, entraînement (MLflow, gate), inférence batch | L5 |
| `bi/` | Publication Gold → Postgres `serving`, provisioning du dashboard Metabase | L6 |
| `docs/` | Sujet, **dossier d'architecture + post-mortem** (`docs/dossier/`, sources Markdown et Mermaid, PDF via `make dossier`), ADR 0001–0008, SLO, runbook d'incident, registre RGPD des traitements, dictionnaire de données (généré) | L1, L8 |
| `scripts/` | `demo.sh`, e2e-check, incidents simulés, rapport SLO, dictionnaire, échantillon du pack | — |
| `tests/` | Tests unitaires (ingestion, pseudonymisation, streaming, qualité, ML, métriques) | — |

## Environnements

Dev, stage et prod sont séparés même en local : `NEORETAIL_ENV` et `DBT_TARGET` dans `.env`, un fichier warehouse
par target (`warehouse_dev.duckdb`, `warehouse_prod.duckdb`), profils dbt `local`, `dev` et `prod`.

## Développer sans Docker

```bash
conda activate ds        # ou un venv : pip install -r requirements-dev.txt
make lint && make test
export LAKE_ROOT=./.lake PACK_DIR=./tests/fixtures/pack_sample DBT_TARGET=local PYTHONPATH=src
python -m neoretail.ingest all --history            # échantillon versionné du pack (~100 Ko)
python -m neoretail.ingest pos_sales 2026-08-31     # une source, un jour
cd dbt && dbt build --profiles-dir .
```

La CI (`.github/workflows/ci.yml`) exécute ce parcours de bout en bout à chaque push : ruff, pytest, ingestion,
dbt build, dictionnaire à jour, qualité, build des images.
