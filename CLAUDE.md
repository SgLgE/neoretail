# NeoRetail — contexte projet pour Claude Code

Projet M2 Data Engineer 2025–2026, équipe de 4 : Hadrien Lennon (A, archi/DevOps), Enzo Michon (B, ingestion),
Benoit Rousseau (C, dbt/qualité), Ahmed Sfaxi (D, ML/BI) ; encadrant Foued Derraz (dépôt `github.com/SgLgE/neoretail`, privé).
Sujet : **NeoRetail**, plateforme data omnicanale en **lakehouse Bronze/Silver/Gold**
(1er sujet du PDF, versionné dans `docs/sujet/WireHousing_Data-4.pdf`, pages 1–4). Le 2e sujet du PDF
(StarNova, Data Warehouse, pages 5–8) n'est PAS le nôtre.
Langue de travail : français (code commenté en français, commits en français).

## Barème (100 pts) — guide les priorités
Architecture/sécurité/RGPD 15 · Batch Airflow 12 · Streaming Kafka→Bronze 12 · dbt Silver/Gold 14 ·
Qualité GE 10 · ML MLflow 14 · BI 8 · CI/CD-Docker-observabilité 10 · Soutenance 5 (**pas de soutenance** : rendu = dossier PDF + post-mortem + dépôt Git ;
les preuves d'exécution sont en annexe A du dossier, le README guide la vérification par le correcteur).
Pour ≥ 16/20 : zéro fail critique, couverture qualité > 80 % des tables Gold, lineage exploitable,
amélioration mesurable d'un KPI (ex. MAPE forecast < 15 %).
Livrables : L1 dossier d'architecture PDF · L2 repo Git · L3 pipelines (DAG batch ≥ 2 sources, topic Kafka +
consumer → Bronze, dbt stg_/int_/dim_/fct_) · L4 GE + data docs + data contracts YAML · L5 ML + MLflow +
inférence · L6 dashboard 3–5 KPI · L7 observabilité + alerting simulé · L8 démo end-to-end (sans soutenance : preuves en annexe du dossier ;
incident simulé + reprise) · post-mortem 1 page (3 risques + mitigations).

## Stack et organisation du dépôt
- Docker Compose (16 services : + docs, pushgateway, alert-sink) : Postgres 16, MinIO (S3), Redpanda (Kafka) + console, Airflow 2.10.5
  (LocalExecutor), MLflow 3.1, Metabase, Prometheus, Grafana, statsd-exporter, producer/consumer streaming.
- `src/neoretail/` lib partagée : `config.py` (env), `lake.py` (écriture Delta idempotente, replaceWhere par
  partition), `pseudo.py` (HMAC-SHA256 salé), `ingest.py` (pack `.csv.gz`/`.jsonl.gz` → Bronze, modes historique et
  quotidien, partition `_partition_date` = date métier ; cf. ADR 0004).
- `dags/` : `neoretail_batch_daily` (ingest 9 sources du pack → dbt build → quality_checks → publish_gold_to_serving),
  `neoretail_ml_daily`. `max_active_runs=1` (DuckDB = un seul écrivain).
- `streaming/` : `replay_pack.py` (rejeu du clickstream du pack trié par event_ts, débit `REPLAY_RATE`, 0,5 % de
  messages corrompus pour la DLQ, reprise déterministe via les high watermarks du topic) + `consumer.py`
  (micro-batchs de 5 000, commit offsets APRÈS écriture Delta = at-least-once, DLQ `clickstream.events.dlq` pour
  JSON cassé / champs manquants / event_ts illisible / type inconnu, lineage `_kafka_*`, latence = timestamp
  Kafka → écriture, métriques Prometheus :8000). Topic persistant (volume `redpanda-data`).
- `dbt/` : dbt-duckdb. Sources Bronze lues via `delta_scan()` sur MinIO. Silver = `stg_*` (10 sources),
  `int_*` (règles : `dq_issue` = bloquant, `is_*` = warn) et `dq_quarantine`. Gold (12 tables) = dims
  customer/product/store/date/channel, `fct_sales` (magasin), `fct_order_lines`, `fct_orders`, `fct_returns`,
  `fct_web_funnel_daily`, `kpi_channel_daily`, `kpi_daily`. Macros `latest_snapshot`, `surrogate_key`, `date_key`.
  Profils `local` / `dev` / `prod`.
- `quality/` : `contracts/*.yml` → `run_checks.py` génère 2 suites GE 1.x par table (bloquante `contract__*`,
  warn `…__warn` avec `mostly`) + fraîcheur (`sla.freshness_column` ≥ ds) + complétude (`completeness.yml`,
  1 − quarantaine/source) + PII interdites → data docs + `reports/quality_<ds>.json` (exit 1 si bloquant KO).
- Docs publiées : service nginx `docs` sur :8082 (portail `infra/docs-portal/` : dbt docs + lineage, data docs GE,
  dictionnaire, ADR), régénérées par la tâche `publish_docs` du DAG. `docs/data_dictionary.md` est GÉNÉRÉ
  (`scripts/gen_data_dictionary.py` : descriptions dbt de `_marts.yml` + contrats + types) ; la CI vérifie qu'il est
  à jour → toute modif de colonne Gold = mettre à jour `_marts.yml` puis régénérer.
- `ml/` : forecast omnicanal catégorie × jour (ADR 0006). `train_forecast.py` : HGB régularisé + quantiles P10/P90,
  baselines naïf J-7 / moyenne mobile 28, diagnostics de saisonnalité loggés, gate (MAPE < 15 % ET < naïf ET ≤ meilleure
  baseline + 0,5 pt) → registry `neoretail_demand_forecast`. `predict_batch.py --as-of` → `gold.forecast_demand`
  (une origine par run). MLflow 3 : modèles = logged models `models:/m-…` (résolus via `search_logged_models` ;
  `runs:/<run>/model` n'existe plus et BLOQUE). `airflow dags test neoretail_ml_daily 2026-08-31T03:00:00+00:00`
  (pas minuit, sinon le sensor attend un run batch inexistant).
- `bi/publish_gold.py` : copie Gold DuckDB → Postgres `serving` (rôle lecture seule `bi_reader`) pour Metabase.
- `docs/` : ADR 0001–0008, `slo.md`, `incident_runbook.md`, `data_dictionary.md` (généré), `team_plan.md`,
  **`dossier/`** (L1 + post-mortem : `dossier_architecture.md`, `postmortem.md`, `diagrams/*.mmd` → `img/*.png`,
  `style.css`, `cover.html`, `print.js` ; `make dossier` = scripts/build_dossier.sh, Docker seul : mermaid-cli + pandoc +
  Chromium de l'image mermaid-cli). PDF commités (17 p. dont garde + sommaire ; post-mortem 1 p.). `architecture.md` = renvoi.
  Toute modif de chiffre/archi → mettre à jour le dossier puis `make dossier`. Compter les pages avec `pdfinfo` (mdls = cache).
- CI GitHub Actions : ruff (règles explicites, version épinglée), pytest, pipeline e2e hors Docker, dbt build,
  quality, build des images. CI verte.

## Commandes
**`make demo`** (tout en une commande, chronométré : scripts/demo.sh) · `make env` · `make pack` · `make up` · `make load-history` · `make ps` · `make down` (garde les volumes) · `make clean` (efface tout) ·
`make backfill START=... END=...` (défaut 2026-08-25..31) · `make pack-sample` · `make train` · `make predict` · `make quality` · `make docs` (portail :8082) · `make dictionary` ·
`make logs s=consumer` · `make e2e-check` · `make test` · `make lint`.
UIs : Airflow :8080 (admin/admin) · MinIO :9001 · Redpanda :8088 · **MLflow :5050** · Metabase :3000 ·
Grafana :3001 · Prometheus :9090 · Pushgateway :9091 · alert-sink :8099 · docs :8082 · métriques consumer :8000/metrics.

## Problèmes déjà réglés — ne pas les réintroduire
- **MinIO** : images retirées de Docker Hub puis quay.io → image `cgr.dev/chainguard/minio:latest`
  (`user: "0:0"`) ; bucket créé par `amazon/aws-cli` (boucle d'attente). Pas de healthcheck `mc`.
- Local : `make lint`/`make test` doivent tourner avec l'env conda `ds` actif (deps installées depuis
  `requirements-dev.txt` le 2026-12-02) ; l'env `base` n'a pas `deltalake`.
- **Port 5000** pris par AirPlay sur macOS → MLflow exposé en `5050:5000` (interne reste `mlflow:5000`).
- Le service `consumer` doit avoir sa section `build` (sinon compose tente un pull).
- `PYTHONUNBUFFERED=1` dans l'image streaming (sinon logs vides).
- Makefile : variable `PYTHON` (= `python` de l'env actif, sinon `python3`) ; sur le Mac, `python3` = Python
  système sans dépendances. Environnement local = **conda `ds`** (pas de `.venv`).
- Docker Desktop : 10 Go RAM alloués (Mac Apple Silicon, 24 Go).

## État actuel (déc. 2026)
- **Plateforme validée de bout en bout dans Docker avec le pack (2026-12-02)** : `make clean` → `make up` →
  `make load-history` (3,37 M lignes en 10 s) → `make backfill` (7 runs 2026-08-25..31, 0 échec ; ~1,5 min/run :
  dbt 12 s, qualité 14 s, publication Postgres ~1 min) → `make e2e-check` = OK. Rejeu clickstream 1 M évts en 500 s
  (REPLAY_RATE=2000) : 995 025 en Bronze + 4 975 en DLQ, 0 doublon, 0 erreur d'écriture, latence ~11 s, lag 0.
  Gold : 12 tables, contrats 12/12, 12 tables publiées dans serving. Dernier KPI (31/08) : CA 364 913 €,
  panier en ligne 316 €, retour 2,8 %, conversion 24,9 %.
- Piège : le Mac sur batterie se met en veille et gèle Docker (backfill figé 54 min, « Heartbeat recovered »).
  Brancher le secteur ou lancer `caffeinate -i` pendant les longs traitements.
- Données = **pack du prof**, décompressé dans `data/pack/neoretail_bigdata_pack/` (hors Git). Le générateur
  maison est supprimé. Tests et CI utilisent `tests/fixtures/pack_sample/` (~100 Ko, FK cohérentes).
- ML (Docker, pack) : MAPE 4,79 % (naïf J-7 6,89 %, moyenne mobile 4,81 %), backtest 25–31/08 MAPE 4,6 %,
  couverture P10–P90 76 %. DAG ML 4/4 vert.

## Pack de données fourni par le prof (À INTÉGRER — priorité n°1)
Fichier `neoretail bigdata pack M2-20261202.zip` → à décompresser dans `data/pack/` (hors Git, ~90 Mo).
Contenu (`neoretail_bigdata_pack/`) : `raw/{customers,products,stores,orders(orders+order_items),pos,returns,erp}`
en `.csv.gz`, `stream/clickstream.jsonl.gz`, `cdc/customer_updates.jsonl.gz`, `metadata/`. 3,37 M lignes.
Période : 2025-01-01 → 2026-08-31.
- customers 100k (email/phone déjà pseudonymisés, 100 `region` NULL voulus) · products 20k (colonnes SCD,
  1 version/produit) · stores 200 · orders 500k (web/mobile/marketplace) · order_items 1M · pos_sales 500k
  (28 % client NULL) · returns 100k · gl_entries 100k · clickstream 1M · CDC 50k (49 014 U / 986 D).
- Sain : aucune clé en double, aucune FK orpheline, montants cohérents à 0,04 € près (net_amount calculé sur un
  prix plus précis que unit_price : on garde net_amount source). ~0,8 % des lignes vendues sous le coût (marge < 0).
- **Incohérences (→ règles qualité + quarantaine)** : retour dont le produit n'est pas dans la commande
  (99,99 %) ; retour avant la commande (~50 %) ; retours sur commandes annulées (3 009) ; 67 689 commandes
  sans lignes (dont 55 517 « delivered ») ; sessions clickstream incohérentes (s'étalent sur des mois,
  plusieurs clients/session) ; aucune saisonnalité (ventes uniformes par heure/jour/mois) ;
  gl_entries sur une seule date ; CDC sur un seul timestamp (10 679 clients avec plusieurs maj ambiguës).
- **Pas de stocks** → abandonner le KPI rupture ; le remplacer par taux de retour / performance par canal.

## Avancement priorité n°1 (intégration du pack) — décisions validées le 2026-12-02
Décisions : (1) chargement historique unique + quotidien sur les derniers jours ; (2) HMAC sur customer_id
partout ; (3) quarantaine bloquante seulement pour les clés invalides et les retours sur commandes annulées, les 2
autres anomalies des retours en `warn` (défauts connus de la source) ; (4) générateur supprimé.
Workflow : après chaque étape, `make lint` + `make test`, puis commit, push si vert, et mise à jour de ce fichier.
- [x] **A. Ingestion → Bronze** : 9 sources (+ orders, order_items, gl_entries, customer_updates), modes
  `--history` / quotidien, `inventory` retiré, PII minimisées (customer_key, email/phone_pseudo supprimés),
  échantillon de test, ADR 0004.
- [x] **B. dbt** : 10 stg_*, 4 int_* + dq_quarantine, 12 tables Gold, 116 tests dbt verts, ADR 0005.
  Contrats alignés structurellement sur le nouveau Gold (12/12, couverture 100 %). inventory/stockout et
  fct_web_sessions supprimés. Conversion web = purchase / product_view (sessions du pack incohérentes).
  Validé sur le pack complet (hors Docker) : quarantaine = 3 009 retours sur commandes annulées ; warn = 96 982
  produits hors commande, 48 324 retours avant commande, 67 689 commandes sans lignes. CA 225 M€ (magasin 91 M€),
  panier en ligne ~319 €, taux de retour en ligne 3,3 %, conversion 25 %. CI rejouée en local : verte.

- [x] **C. Qualité** : règles warn (cible 95 %) sur les 3 défauts connus + region NULL + vraisemblance des KPI ;
  fraîcheur bloquante ; complétude (pos/orders/items ≥ 99 % bloquant, retours ≥ 95 % warn) ; 4 tests unitaires ;
  dictionnaire généré ; docs publiées sur :8082. Docker (pack complet) : 12/12 contrats bloquants OK, 3 warn
  attendus (has_no_lines, is_product_not_in_order, is_return_before_order), complétude retours 96,99 %.
  Incident démontrable : `run_checks.py --ds 2026-09-05` → FRAÎCHEUR KO, exit 1.
- [x] **D. Rejeu clickstream** (fait avant C) : `streaming/replay_pack.py` remplace le simulateur (supprimé),
  consumer adapté, 5 tests streaming sans Kafka, `make e2e-check` (scripts/e2e_check.py). Validé dans Docker
  (voir État actuel). Correctif : `make backfill` inclut le jour END (DAG à 02:00 → borne `END`T23:59:59).
- [x] **BI Metabase** (ADR 0008) : `make bi-setup` (bi/setup_metabase.py, API REST, idempotent) → admin
  `admin@neoretail.local` / `NeoRetail-BI-2026`, base `serving` en `bi_reader` (schéma gold, SELECT seul),
  collection NeoRetail, 11 questions SQL natives, dashboard « NeoRetail — Pilotage » (http://localhost:3000/dashboard/2
  sur l'install actuelle ; l'id peut changer après make clean, le script l'affiche). Base H2 persistée (volume
  `metabase-data`). Valeurs 30 j : CA 11,1 M€, panier en ligne 318 €, retour 3,3 %, conversion 24,7 %, MAPE 4,6 %.
- [x] **E. Finitions** : `make demo` (scripts/demo.sh : prérequis, up, attente services, load-history, attente fin du
  rejeu + lag 0, backfill, train, predict, bi-setup, e2e-check ; chronométré → reports/demo_timings.md ; caffeinate
  auto sur Mac) ; README démarrage rapide + parcours de vérification ; Metabase en français (`11 127 071 €`, suffixe € car
  le style currency met le symbole devant) ; REPLAY_RATE=2000 par défaut. Run complet `make clean && make demo` (2026-12-02) :
  OK du premier coup en 18 min 18 (rejeu 8 min 18, backfill 8 min 35, le reste < 1 min/étape ; images déjà construites),
  e2e-check OK, 0 doublon, MAPE 4,79 %. 15 services up + producer arrêté (normal après le rejeu).

## Rendu sans soutenance (fait le 2026-12-02)
- Plus de soutenance : rendu = dossier PDF + post-mortem + dépôt. Mentions retirées (seules restent « pas de soutenance »).
- Annexe A « Preuves d'exécution » du dossier : captures réelles (docs/dossier/img/preuves/ : Airflow, MLflow, Metabase,
  Grafana FIRING/RESOLVED de l'incident A), sortie e2e-check et durées du run final `make clean && make demo`
  (19 min 42, RÉSULTAT OK). README orienté correcteur (Rendu, Parcours de vérification, Démo / vérification).
- Schémas lisibles à l'impression : figures `{.paysage}` (page A4 paysage, @page nommée) et `{.pleine-page}` dans
  style.css ; mermaid.json police 22 px, useMaxWidth false ; étoile découpée en 2 (etoile_magasin, etoile_en_ligne).
  Mesurer la lisibilité : texte ≈ police × largeur page (1017 px paysage, 688 px portrait) / largeur naturelle du SVG.
  Dossier 31 p., post-mortem 1 p. Vérifier les pages avec pdftoppm (alpine + poppler) en planches.
- e2e-check : attendus Bronze recalculés après effacements RGPD (99 015 clients, 49 534 maj CDC).

## Durcissement (2026-12-02, après les livrables)
- Images MinIO/aws-cli épinglées par digest d'index multi-arch (`tests/test_compose.py` refuse tout `latest` sans digest).
- Consumer crash-only : `MAX_WRITE_FAILURES=6` échecs d'écriture -> exit 1 sans commit -> relance Docker
  (`restart: unless-stopped`). Un `stop` manuel n'est pas relancé : l'incident A marche toujours (testé).
- RGPD art. 17 : `src/neoretail/rgpd.py` (tâche `rgpd_erasure` entre bronze et dbt_deps, `make rgpd-erase`, aussi après
  `load-history`) : client supprimé de bronze.customers, U du CDC supprimés (D gardé sans attributs), transactions
  anonymisées (hash NULL -> membre UNKNOWN), VACUUM si table modifiée (clickstream : rétention 1 h, consumer concurrent).
  dbt : macro `forget_erased` (dbt/macros/rgpd.sql) à l'entrée de Silver ; NULL client = valide (plus de quarantaine
  unknown_customer) ; test `assert_rgpd_erasure_applied` (117 tests dbt). Pack : 985 clients effacés.
- Piège : `gen_data_dictionary.py` lit les types dans DUCKDB_PATH -> régénérer avec le warehouse de la CI
  (sinon 150 lignes de diff de types).

## Étapes suivantes (demandées le 2026-12-02)
- [x] **ML** (option « forecast omnicanal » choisie) : voir ADR 0006 et État actuel.
- [x] **Observabilité** (ADR 0007) : Pushgateway (SLI batch/qualité/ML via `neoretail.metrics.push`, jamais bloquant),
  recording rules `slo:*` (`infra/prometheus/slo_rules.yml`), 11 alertes Grafana provisionnées → webhook `alert-sink`
  (:8099, `data/alerts/alerts.jsonl`), dashboard « NeoRetail — SLO & alerting » (accueil Grafana), `make slo`.
  Testé : consumer arrêté → FIRING en ~2 min, RESOLVED < 1 min après redémarrage. Piège : statsd-exporter lit son
  mapping au démarrage seulement (`docker compose restart statsd-exporter` après modif).
- [x] **Incidents simulés + reprise** (`docs/incident_runbook.md`, testés dans Docker) :
  A `make incident-stream` / `make recover-stream` (consumer KO + rafale 60k → ConsumerDown FIRING ~1 min 30,
  rattrapage 20 s, RESOLVED, doublons absorbés en Silver) ; B `make incident-batch` / `make recover-batch`
  (livraison pos_sales du 31/08 corrompue 30 % → quarantaine unknown_store, quality KO, Gold non publié, alertes
  Completeness + QualityBlocking ; reprise = DAG du jour rejoué, 500 000 ventes exactes). Complétude désormais
  mesurée sur le JOUR traité (sur l'historique, 257 lignes = 0,05 % : invisible). Piège : `backfill -t` inclut
  l'amont sauf `-i`, et `-i` ignore aussi les dépendances internes (dbt_build ∥ publish_docs → verrou DuckDB) →
  `airflow tasks run --local -A -f` tâche par tâche. e2e-check lit la DLQ via les offsets Redpanda (Prometheus).
  Bronze clickstream contient maintenant ~59 700 doublons volontaires (démo A) + 312 évts de DLQ récupérés.

## Reste à faire (ordre de priorité)
1. Intégrer le pack (voir avancement ci-dessus) : ingestion `.csv.gz` → Bronze (nouvelles sources orders, order_items, gl_entries, cdc),
   adapter dbt (`fct_orders` web + `fct_sales` magasin, dims), contrats, dictionnaire ; rejeu du clickstream
   du pack dans Kafka à la place du simulateur.
2. Qualité : règles GE sur les incohérences ci-dessus, quarantaine, data docs publiées.
3. ML : forecast (MAPE < 15 % atteignable mais demande sans saisonnalité — à expliquer) ou churn/retours ;
   entraînement + inférence dans la plateforme.
4. ~~BI Metabase~~ : fait (make bi-setup).
5. Observabilité : alertes Grafana, mesure des SLO ; incident simulé + reprise pour la démo.
6. Bonus : SCD2 `dim_customer` avec le CDC ; Gold en Delta + catalogue dédié si le prof l'exige
   (question posée : DuckDB + dbt docs suffisent-ils comme metastore/catalogue ?).
7. ~~Livrables L1 + post-mortem~~ : faits (`make dossier`, 2026-12-02), plus aucun TODO. Registre RGPD :
   `docs/registre_traitements.md`. Restent à l'équipe : valider la « répartition retenue » des rôles (§ 1.4, team_plan) ;
   remplir `docs/dossier/retours_personnels.md` (intégré en annexe par `make dossier` quand plus aucun `*À remplir*`) ;
   faire valider durées de conservation et position catalogue (§ 6.3). Répartition des rôles validée. Ne rien affirmer d'invérifiable dans le dossier
   (pas de branches/PR : historique = commits directs sur main). Intitulés RNCP38919 = page 4 du sujet.
8. Pas de soutenance (décision du 2026-12-02) : rendu = dossier + post-mortem + dépôt ; preuves d'exécution en annexe A
   (`docs/dossier/img/preuves/`), répartition des rôles validée par l'équipe.

## Règles de travail
- Ne jamais committer `.env`, `data/`, `*.duckdb`. Garder la CI verte (`make lint`, `make test`).
- Pipelines idempotents, schémas versionnés, une décision d'archi = un ADR court dans `docs/adr/`.
- Mentionner que la base de code a été initiée avec l'aide d'une IA (déjà dit au prof).
