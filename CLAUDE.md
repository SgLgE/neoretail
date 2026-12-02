# NeoRetail — contexte projet pour Claude Code

Projet M2 Data Engineer 2025–2026, équipe de 4 (dépôt `github.com/SgLgE/neoretail`, privé).
Sujet : **NeoRetail**, plateforme data omnicanale en **lakehouse Bronze/Silver/Gold**
(1er sujet du PDF `WireHousing_Data-4.pdf`). Le 2e sujet du PDF (StarNova, Data Warehouse) n'est PAS le nôtre.
Langue de travail : français (code commenté en français, commits en français).

## Barème (100 pts) — guide les priorités
Architecture/sécurité/RGPD 15 · Batch Airflow 12 · Streaming Kafka→Bronze 12 · dbt Silver/Gold 14 ·
Qualité GE 10 · ML MLflow 14 · BI 8 · CI/CD-Docker-observabilité 10 · Soutenance 5.
Pour ≥ 16/20 : zéro fail critique, couverture qualité > 80 % des tables Gold, lineage exploitable,
amélioration mesurable d'un KPI (ex. MAPE forecast < 15 %).
Livrables : L1 dossier d'architecture PDF · L2 repo Git · L3 pipelines (DAG batch ≥ 2 sources, topic Kafka +
consumer → Bronze, dbt stg_/int_/dim_/fct_) · L4 GE + data docs + data contracts YAML · L5 ML + MLflow +
inférence · L6 dashboard 3–5 KPI · L7 observabilité + alerting simulé · L8 soutenance (démo end-to-end,
incident simulé + reprise) · post-mortem 1 page (3 risques + mitigations).

## Stack et organisation du dépôt
- Docker Compose (13 services) : Postgres 16, MinIO (S3), Redpanda (Kafka) + console, Airflow 2.10.5
  (LocalExecutor), MLflow 3.1, Metabase, Prometheus, Grafana, statsd-exporter, producer/consumer streaming.
- `src/neoretail/` lib partagée : `config.py` (env), `lake.py` (écriture Delta idempotente, replaceWhere par
  partition), `pseudo.py` (HMAC-SHA256 salé), `ingest.py` (CSV → Bronze).
- `dags/` : `neoretail_batch_daily` (ingest 6 sources → dbt build → quality_checks → publish_gold_to_serving),
  `neoretail_ml_daily`. `max_active_runs=1` (DuckDB = un seul écrivain).
- `streaming/` : producer (simulateur) + consumer (micro-batchs, commit offsets APRÈS écriture Delta =
  at-least-once, DLQ `clickstream.events.dlq`, métriques Prometheus :8000).
- `dbt/` : dbt-duckdb. Sources Bronze lues via `delta_scan()` sur MinIO. Silver = `stg_*`/`int_*`, Gold =
  `dim_*`/`fct_*`/`kpi_daily`. Profils `local` / `dev` / `prod`.
- `quality/` : `contracts/*.yml` → `run_checks.py` génère les suites Great Expectations 1.x + data docs.
- `ml/` : `train_forecast.py` (HGB, MLflow, gate MAPE < 15 %), `predict_batch.py` → `gold.forecast_demand`.
- `bi/publish_gold.py` : copie Gold DuckDB → Postgres `serving` (rôle lecture seule `bi_reader`) pour Metabase.
- `docs/` : ADR 0001–0003, `slo.md`, `data_dictionary.md`, `architecture.md` (brouillon), `team_plan.md`.
- CI GitHub Actions : ruff (règles explicites, version épinglée), pytest, pipeline e2e hors Docker, dbt build,
  quality, build des images. CI verte.

## Commandes
`make env` · `make data` · `make up` · `make ps` · `make down` (garde les volumes) · `make clean` (efface tout) ·
`make backfill START=... END=...` · `make train` · `make predict` · `make quality` · `make dbt-docs` ·
`make logs s=consumer` · `make test` · `make lint`.
UIs : Airflow :8080 (admin/admin) · MinIO :9001 · Redpanda :8088 · **MLflow :5050** · Metabase :3000 ·
Grafana :3001 · Prometheus :9090 · métriques consumer :8000/metrics.

## Problèmes déjà réglés — ne pas les réintroduire
- **MinIO** : images retirées de Docker Hub puis quay.io → image `cgr.dev/chainguard/minio:latest`
  (`user: "0:0"`) ; bucket créé par `amazon/aws-cli` (boucle d'attente). Pas de healthcheck `mc`.
- **Port 5000** pris par AirPlay sur macOS → MLflow exposé en `5050:5000` (interne reste `mlflow:5000`).
- Le service `consumer` doit avoir sa section `build` (sinon compose tente un pull).
- `PYTHONUNBUFFERED=1` dans l'image streaming (sinon logs vides).
- Makefile : variable `PYTHON` (= `python` de l'env actif, sinon `python3`) ; sur le Mac, `python3` = Python
  système sans dépendances. Environnement local = **conda `ds`** (pas de `.venv`).
- Docker Desktop : 10 Go RAM alloués (Mac Apple Silicon, 24 Go).

## État actuel (déc. 2026)
- Plateforme démarrée et validée en local : streaming OK (3 600+ évts en Bronze, latence ~10 s, 0 erreur,
  DLQ ~0,6 % voulu) ; batch OK sur les premiers jours (0 échec). Backfill interrompu volontairement
  (reprendre : `make backfill START=2026-07-25 END=2026-10-22`, idempotent).
- Données actuelles = **générateur maison** `scripts/generate_data.py` (seed 42).
- ML : MAPE 18 % (baseline naïve J-7 : 21 %) sur données générées ; jamais lancé dans Docker.

## Pack de données fourni par le prof (À INTÉGRER — priorité n°1)
Fichier `neoretail bigdata pack M2-20261202.zip` → à décompresser dans `data/pack/` (hors Git, ~90 Mo).
Contenu (`neoretail_bigdata_pack/`) : `raw/{customers,products,stores,orders(orders+order_items),pos,returns,erp}`
en `.csv.gz`, `stream/clickstream.jsonl.gz`, `cdc/customer_updates.jsonl.gz`, `metadata/`. 3,37 M lignes.
Période : 2025-01-01 → 2026-08-31.
- customers 100k (email/phone déjà pseudonymisés, 100 `region` NULL voulus) · products 20k (colonnes SCD,
  1 version/produit) · stores 200 · orders 500k (web/mobile/marketplace) · order_items 1M · pos_sales 500k
  (28 % client NULL) · returns 100k · gl_entries 100k · clickstream 1M · CDC 50k (49 014 U / 986 D).
- Sain : aucune clé en double, aucune FK orpheline, montants cohérents (net = qty×prix×(1−remise)).
- **Incohérences (→ règles qualité + quarantaine)** : retour dont le produit n'est pas dans la commande
  (99,99 %) ; retour avant la commande (~50 %) ; retours sur commandes annulées (3 009) ; 67 689 commandes
  sans lignes (dont 55 517 « delivered ») ; sessions clickstream incohérentes (s'étalent sur des mois,
  plusieurs clients/session) ; aucune saisonnalité (ventes uniformes par heure/jour/mois) ;
  gl_entries sur une seule date ; CDC sur un seul timestamp (10 679 clients avec plusieurs maj ambiguës).
- **Pas de stocks** → abandonner le KPI rupture ; le remplacer par taux de retour / performance par canal.

## Reste à faire (ordre de priorité)
1. Intégrer le pack : ingestion `.csv.gz` → Bronze (nouvelles sources orders, order_items, gl_entries, cdc),
   adapter dbt (`fct_orders` web + `fct_sales` magasin, dims), contrats, dictionnaire ; rejeu du clickstream
   du pack dans Kafka à la place du simulateur.
2. Qualité : règles GE sur les incohérences ci-dessus, quarantaine, data docs publiées.
3. ML : forecast (MAPE < 15 % atteignable mais demande sans saisonnalité — à expliquer) ou churn/retours ;
   entraînement + inférence dans la plateforme.
4. BI Metabase : CA par canal, panier moyen, taux de retour, conversion web, prévision vs réel.
5. Observabilité : alertes Grafana, mesure des SLO ; incident simulé + reprise pour la démo.
6. Bonus : SCD2 `dim_customer` avec le CDC ; Gold en Delta + catalogue dédié si le prof l'exige
   (question posée : DuckDB + dbt docs suffisent-ils comme metastore/catalogue ?).
7. Livrables : dossier d'architecture PDF, post-mortem, répétition soutenance.

## Règles de travail
- Ne jamais committer `.env`, `data/`, `*.duckdb`. Garder la CI verte (`make lint`, `make test`).
- Pipelines idempotents, schémas versionnés, une décision d'archi = un ADR court dans `docs/adr/`.
- Mentionner que la base de code a été initiée avec l'aide d'une IA (déjà dit au prof).
