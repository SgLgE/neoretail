# 1. Contexte et objectifs

## 1.1 Le besoin

NeoRetail est un distributeur omnicanal fictif. Il vend dans **200 magasins physiques** et sur **trois canaux en ligne** : web, application mobile et marketplace. Aujourd'hui, ses données sont dispersées entre les caisses (POS), la plateforme e-commerce, l'ERP comptable, le référentiel clients et produits, et le clickstream du site. Le métier ne peut donc pas répondre de façon fiable à des questions simples : quel est le chiffre d'affaires par canal hier ? Quel est le taux de retour ? Combien de vues produit se transforment en achat ?

Le projet construit une **plateforme data de bout en bout** :

- elle ingère ces sources en **batch** (quotidien) et en **streaming** (clickstream) ;
- elle les historise dans un **lakehouse** à trois zones (Bronze, Silver, Gold) ;
- elle garantit leur **qualité** (data contracts, quarantaine) et leur **conformité RGPD** ;
- elle les expose à un **dashboard décisionnel** et à un **modèle de prévision de la demande** ;
- elle reste **exploitable** : orchestration, idempotence, SLO, alerting, procédures de reprise.

## 1.2 Objectifs mesurables

| Objectif | Indicateur | Cible | Atteint |
|---|---|---|---|
| Publier chaque jour un Gold validé | Fraîcheur Gold à 06:00 | < 26 h | 0,1 h après le run |
| Clickstream exploitable rapidement | Latence p95 Kafka → Bronze | < 60 s | 10,9 s |
| Aucune perte, aucun doublon en Gold | Contrôle de bout en bout `make e2e-check` | 0 écart | 0 écart, 0 doublon |
| Données fiables | Règles bloquantes OK, couverture des tables Gold | 100 %, > 80 % | 100 %, 100 % (13/13) |
| Améliorer un KPI métier | MAPE de la prévision de demande | < 15 % et < baseline | **4,79 %** (naïf J-7 : 6,89 %) |
| Plateforme reproductible | Installation complète en une commande | < 30 min | `make demo` : 18 min 18 |

## 1.3 Périmètre et données

Les données sont celles du **pack fourni** : 3,37 millions de lignes du 01/01/2025 au 31/08/2026. Le pack contient :

- clients (100 k), produits (20 k), magasins (200) ;
- commandes en ligne (500 k) et lignes de commande (1 M) ;
- ventes magasin (500 k) ;
- retours (100 k) ;
- écritures comptables ERP (100 k) ;
- clickstream (1 M événements JSON) ;
- flux CDC du référentiel clients (50 k mises à jour et suppressions).

Le pack **ne contient pas de stocks**. Le KPI « rupture » du sujet est donc remplacé par le **taux de retour** et la **performance par canal** (§ 9).

**Hors périmètre** : déploiement cloud réel, haute disponibilité multi-nœuds, données temps réel autres que le clickstream.

L'architecture est **agnostique du cloud** : chaque brique a un équivalent managé, présenté au § 11.

## 1.4 Équipe, organisation et usage de l'IA

| Membre | Rôle principal | Périmètre et contributions | Barème couvert |
|---|---|---|---|
| **Hadrien Lennon** | Architecte / DevOps | `infra/`, `docker-compose.yml`, CI GitHub Actions, ADR, sécurité et RGPD (secrets, rôles Postgres, pseudonymisation), observabilité (Prometheus, Grafana, SLO, alerting), `make demo`, dossier d'architecture | Architecture/sécurité/RGPD 15 + CI/CD-Docker-observabilité 10 |
| **Enzo Michon** | Data engineer — ingestion | `dags/` (DAG batch, backfill, reprise), `src/neoretail/` (ingestion du pack, écriture Delta idempotente), `streaming/` (rejeu Kafka, consumer at-least-once, DLQ), incident A | Batch Airflow 12 + Streaming 12 |
| **Benoit Rousseau** | Analytics engineer | `dbt/` (Silver `stg_`/`int_`, quarantaine, Gold en étoile, couche sémantique), `quality/` (data contracts, Great Expectations, complétude, data docs), dictionnaire de données, incident B | dbt Silver/Gold 14 + Qualité 10 |
| **Ahmed Sfaxi** | Data scientist / MLOps et BI | `ml/` (features, forecast, gate, MLflow, inférence batch), `bi/` (publication `serving`, dashboard Metabase provisionné), échantillon de test du pack | ML 14 + BI 8 |

**Répartition retenue** : chacun est **propriétaire** de son périmètre ; il le code, le documente et le présente. Le dossier, le post-mortem et la soutenance sont réalisés à quatre.

**Répartition retenue pour la soutenance** (démo de bout en bout, ~20 min) : Hadrien présente le contexte, l'architecture et la sécurité ; Enzo l'ingestion et l'incident A (panne du consumer) ; Benoit le modèle Gold, la qualité et l'incident B (livraison corrompue) ; Ahmed le forecast et le dashboard. Hadrien conclut avec les SLO et le post-mortem.

**Méthode de travail.**

- Dépôt Git unique avec CI GitHub Actions : lint ruff, 34 tests pytest, pipeline de bout en bout hors Docker, `dbt build`, qualité, construction des images.
- Une décision d'architecture = un ADR court (8 ADR, résumés au § 11).
- Commits en français.

> **Assistance d'une IA.** La base de code (pipelines, modèles dbt, contrats, scripts d'exploitation, documentation) a été **développée avec l'assistance d'une IA, Claude (Anthropic)**, utilisée comme assistant de programmation. L'équipe a gardé la maîtrise du projet :
>
> - elle a fixé les choix d'architecture (ADR) et les arbitrages métier (politique de quarantaine, choix du cas ML) ;
> - elle a **relu et validé** le code produit ;
> - elle l'a **testé** : tests automatisés, CI, runs complets dans Docker, incidents simulés.
>
> Chaque chiffre de ce dossier provient d'une exécution réelle de la plateforme sur le pack complet.

# 2. Architecture logique

![Architecture logique : sources, ingestion, zones du lakehouse, usages et gouvernance transverse](img/logique.png){width=100%}

L'architecture suit le modèle **médaillon** d'un lakehouse, en cinq couches :

1. **Sources.** Sept familles de fichiers du pack. Six sont livrées en batch (CSV compressés). Le clickstream est **rejoué** dans Kafka pour simuler un flux continu (§ 3.2).
2. **Ingestion.**
    - Airflow orchestre un DAG quotidien qui charge les 9 tables batch dans Bronze.
    - Un consumer Python lit le topic Kafka par micro-batchs et écrit dans Bronze.
    - Les deux chemins pseudonymisent l'identifiant client **avant la première écriture**.
3. **Lakehouse.**
    - Bronze conserve le brut, versionné : Delta Lake sur stockage objet S3.
    - Silver nettoie, type, dédoublonne et applique les règles qualité.
    - Gold expose un **schéma en étoile** et des tables de KPI : c'est la couche sémantique.
4. **Usages.**
    - Le Gold validé est publié dans une base Postgres `serving`, lue par Metabase via un rôle en lecture seule.
    - Le modèle de prévision lit Gold et y réécrit ses prévisions (`forecast_demand`).
5. **Gouvernance transverse.**
    - Data contracts YAML exécutés par Great Expectations.
    - Catalogue et lineage (dbt docs), dictionnaire de données généré.
    - Métriques, SLO et alertes (Prometheus et Grafana).

**Principe directeur : un consommateur ne voit jamais une donnée non validée.** La publication vers `serving` ne s'exécute que si les contrôles qualité du jour sont verts. Sinon, le dashboard continue d'afficher les dernières données validées (démontré par l'incident B, § 8.4).

## 2.1 Zones du lakehouse

![Zones Bronze, Silver et Gold](img/medaillon.png){width=92%}

| Zone | Technologie | Contenu | Règles |
|---|---|---|---|
| **Bronze** | Delta Lake (delta-rs) sur MinIO `s3://lakehouse/bronze/` | 10 tables : 9 batch + clickstream. Colonnes source en texte. Métadonnées `_partition_date` (date métier), `_ingested_at`, `_source` ; lineage Kafka `_kafka_partition/offset/ts`. | Append-only ou `replaceWhere` sur la partition du jour, donc **idempotent**. PII pseudonymisées, colonnes inutiles supprimées (minimisation). Historique Delta = *time travel* pour l'audit, sauf sur les tables purgées au titre du RGPD (VACUUM, § 7.1). |
| **Silver** | dbt-duckdb (lecture `delta_scan`) | 10 `stg_*` (typage, dédoublonnage par clé, dernier snapshot des référentiels). 4 `int_*` qui calculent les règles qualité. `dq_quarantine`. | Une ligne avec un défaut bloquant (`dq_issue`) va en **quarantaine** avec son motif. Un défaut connu de la source passe avec un indicateur `is_*` (warn). |
| **Gold** | dbt-duckdb, puis copie dans Postgres `serving` | 5 dimensions, 5 faits, 2 tables de KPI, prévisions ML (13 tables publiées). | Clés de substitution (`surrogate_key`), grain documenté, contrat de données par table, 117 tests dbt. |

**Pourquoi Silver et Gold ne sont pas en Delta** (ADR 0002) : DuckDB lit Delta nativement et matérialise Silver et Gold dans un fichier unique. Ce choix simplifie le développement local et la CI : pas de cluster Spark ni de metastore Hive. La contrepartie est **un seul écrivain** : le DAG impose `max_active_runs = 1`. Le passage à l'échelle est discuté au § 12.

# 3. Flux de données

## 3.1 Flux batch

![Orchestration Airflow : DAG batch quotidien et DAG ML](img/flux_batch.png){width=62%}

Le DAG `neoretail_batch_daily` s'exécute **tous les jours à 02:00**, pour le jour J-1 (`ds`) :

1. **Ingestion de 9 sources en parallèle** (`neoretail.ingest`).
    - Les faits (ventes, commandes, lignes, retours, écritures, CDC) sont filtrés sur leur **date métier**.
    - La partition `_partition_date = ds` est réécrite par `replaceWhere`. Rejouer un jour ne crée jamais de doublon.
    - Les référentiels (clients, produits, magasins) sont chargés comme snapshot du jour.
    - Un **chargement historique** unique (`make load-history`, 3,37 M lignes en ~10 s) initialise Bronze avant les runs quotidiens (ADR 0004).
2. **`rgpd_erasure`** : les suppressions du CDC sont appliquées à Bronze (§ 7.1). Le snapshot du référentiel réintroduit chaque jour les clients effacés : la purge passe donc après chaque ingestion, avant dbt. Idempotente.
3. **`dbt_build`** : modèles Silver et Gold, puis 117 tests dbt (unicité, non-nullité, relations, valeurs acceptées, effacement RGPD). Durée : ~12 s.
4. **`quality_checks`** : contrats Great Expectations, fraîcheur et complétude du jour (§ 6). Durée : ~14 s. **Un échec bloque la suite.** Un SLA Airflow de 4 h garantit un Gold validé avant 06:00.
5. **`publish_gold_to_serving`** : copie transactionnelle des tables Gold vers Postgres. Durée : ~1 min.
6. **`publish_docs`** régénère le catalogue (dbt docs). **`record_slo_metrics`** pousse les SLI du run (§ 8).

**Reprise.**

- Chaque tâche a 4 retries avec backoff exponentiel.
- Un jour se rejoue avec `make backfill START=… END=…` ou `make recover-batch DS=…`.
- Mesures : backfill de 7 jours en 8 min 35, 0 échec.

Le DAG `neoretail_ml_daily` (03:00) attend la fin du batch (sensor), réentraîne le modèle le lundi, puis produit les prévisions J+1 à J+7 (§ 10).

## 3.2 Flux streaming

![Flux streaming : rejeu, Kafka, consumer at-least-once, DLQ](img/flux_streaming.png){width=100%}

- **Producteur.** `replay_pack.py` rejoue le clickstream du pack, trié par `event_ts`, à un débit réglable (2 000 évts/s par défaut).
    - Clé de partition : `session_id`, ce qui préserve l'ordre par session.
    - 0,5 % de messages volontairement corrompus alimentent la DLQ.
    - Après un redémarrage, la reprise est déterministe grâce aux *high watermarks* du topic.
- **Broker.** Redpanda, compatible avec l'API Kafka. Topic `clickstream.events.v1` : 3 partitions, rétention 7 jours, volume persistant.
- **Consumer.** Il traite des micro-batchs de 5 000 messages ou 10 s.
    - Un message invalide part dans la DLQ `clickstream.events.dlq` avec son motif : JSON cassé, champ manquant, `event_ts` illisible ou type inconnu.
    - **Crash-only** : si l'écriture échoue 6 fois de suite (stockage indisponible), le consumer s'arrête sans committer. Docker le relance (`restart: unless-stopped`) et il reprend au dernier offset commité. Testé : MinIO coupé, relance automatique après ~1 min, rattrapage complet au retour de MinIO.
    - Les messages valides sont pseudonymisés puis écrits en Delta, partition `event_date`.
    - **Les offsets sont commités après l'écriture** : la livraison est *at-least-once* (ADR 0003). Un crash entre l'écriture et le commit rejoue le micro-batch. Les doublons sont absorbés en Silver : `stg_clickstream` garde une ligne par `event_id`.
- **Résultats mesurés** (rejeu complet de 1 M d'événements en 8 min 18) :
    - 995 025 événements en Bronze et 4 975 en DLQ (0,5 %) ;
    - 0 doublon, 0 erreur d'écriture ;
    - latence p95 de 10,9 s, lag final de 0.

**Pourquoi un consumer Python et pas Spark Structured Streaming ?** Au débit visé (quelques milliers d'événements par seconde), un process Python léger suffit. Il tient dans 10 Go de RAM avec 15 autres services et rend explicite la sémantique de livraison (commit manuel). Spark Structured Streaming ou Kafka Connect deviennent la cible au-delà de ~50 k évts/s (§ 12).

# 4. Architecture physique

![Architecture physique : services Docker Compose, ports et volumes](img/physique.png){width=100%}

La plateforme tourne sur **un seul poste**, avec **Docker Compose** (16 services). Elle est organisée en un socle et trois profils activables :

| Profil | Services | Rôle |
|---|---|---|
| socle | `postgres:16`, `minio` (Chainguard), `minio-init`, `airflow-init`, `airflow-webserver`, `airflow-scheduler` (LocalExecutor), `mlflow` 3.1, `docs` (nginx) | Stockage objet, orchestration, métadonnées, tracking ML, portail de documentation |
| `streaming` | `redpanda`, `redpanda-init`, `redpanda-console`, `producer`, `consumer` | Ingestion temps réel |
| `bi` | `metabase` v0.52 | Restitution |
| `obs` | `prometheus`, `pushgateway`, `statsd-exporter`, `grafana` 11.3, `alert-sink` | Observabilité et alerting |

**Choix physiques.**

- **Volumes nommés** : `pg-data`, `minio-data`, `redpanda-data`, `mlflow-data`, `metabase-data`, `pushgateway-data`. `make down` conserve l'état ; `make clean` repart de zéro.
- **Images épinglées** (Redpanda v24.2.7, Grafana 11.3.0, Prometheus v2.55.1…) et 2 images construites : `neoretail/airflow` (dbt, GE, ML) et `neoretail/streaming`.
- **Ressources** : 10 Go de RAM alloués à Docker (Mac Apple Silicon, 24 Go). Le pic se situe pendant le rejeu et le backfill simultanés.
- **Ports** : MLflow est exposé sur `5050` (le port 5000 est pris par AirPlay sur macOS). En interne, il reste `mlflow:5000`.

**Installation reproductible.** Après `git clone`, avec le pack décompressé dans `data/pack/`, la commande **`make demo`** enchaîne 10 étapes chronométrées :

1. prérequis ;
2. `up` (14 s) ;
3. attente des services ;
4. `load-history` (11 s) ;
5. rejeu du clickstream jusqu'au lag 0 (8 min 18) ;
6. backfill de 7 jours (8 min 35) ;
7. `train` (10 s) ;
8. `predict` (3 s) ;
9. `bi-setup` (39 s) ;
10. `e2e-check` (4 s).

Total mesuré depuis `make clean` : **18 min 18**.

# 5. Modèle de données Gold (schéma en étoile)

![Schéma en étoile de la zone Gold](img/etoile.png){width=100%}

**Deux constellations partagent les dimensions conformes** `dim_date`, `dim_product`, `dim_customer` et `dim_channel` :

- le **magasin** (`fct_sales`, une ligne par ticket-article) ;
- le **e-commerce** (`fct_orders` au grain commande, `fct_order_lines` au grain ligne, `fct_returns` au grain retour).

`fct_web_funnel_daily` agrège le clickstream par jour, device et source de trafic.

| Table | Grain | Lignes |
|---|---|---|
| `fct_sales` | vente magasin (ticket × article) | 500 000 |
| `fct_order_lines` | ligne de commande | 1 000 000 |
| `fct_orders` | commande | 500 000 |
| `fct_returns` | retour (hors quarantaine) | 96 991 |
| `fct_web_funnel_daily` | jour × device × source | 9 120 |
| `dim_customer` / `dim_product` / `dim_store` / `dim_date` / `dim_channel` | entité | 100 001 / 20 000 / 200 / 1 095 / 4 |
| `kpi_daily` / `kpi_channel_daily` | jour / jour × canal | 608 / 2 432 |
| `forecast_demand` | origine × jour × catégorie | 42 par origine |

**Choix de modélisation.**

- **Clés de substitution** : hash déterministe de la clé naturelle (macro `surrogate_key`). Elles sont stables d'un run à l'autre, ce qui permet les rechargements partiels.
- **Membre inconnu** : `dim_customer` contient un membre « inconnu » (d'où 100 001 lignes). Les 28 % de ventes magasin sans client gardent ainsi une clé non nulle.
- **Couche sémantique** : `kpi_daily` et `kpi_channel_daily` calculent les définitions métier une seule fois, en SQL versionné (CA net, panier moyen, taux de retour, conversion). Metabase ne recalcule rien.
- **Montants** : on conserve le `net_amount` de la source (écart ≤ 0,04 € avec quantité × prix × remise, dû à un prix plus précis côté source). La marge est calculée sur le coût produit. Environ 0,8 % des lignes ont une marge négative : c'est réel dans le pack, conservé et documenté.
- **SCD** : les dimensions sont en type 1 (dernier snapshot). Le CDC clients est déjà ingéré (`stg_customer_updates`), mais le SCD de type 2 de `dim_customer` reste à faire (§ 12).

# 6. Qualité des données

## 6.1 Data contracts

Chaque table Gold a un **contrat YAML** versionné (`quality/contracts/*.yml`). Il déclare :

- le schéma attendu (colonnes, types, nullabilité) et les clés ;
- les règles métier ;
- le SLA de fraîcheur (`sla.freshness_column`) ;
- les **colonnes interdites** (PII : `customer_id`, `email`, `phone`, `birth_date`…).

`run_checks.py` génère **deux suites Great Expectations 1.x par table** :

- `contract__<table>` (**bloquante**) : schéma, clés uniques et non nulles, domaines de valeurs, montants ≥ 0, fraîcheur `max(date) ≥ ds`, absence de PII ;
- `contract__<table>__warn` (**avertissement**, seuil `mostly = 95 %`) : défauts connus de la source et vraisemblance des KPI (panier moyen, taux de retour, conversion dans des bornes plausibles).

S'y ajoute la **complétude** (`completeness.yml`), calculée **sur le jour traité** : 1 − (lignes en quarantaine / lignes sources). Seuils : ventes, commandes et lignes ≥ 99 % (bloquant) ; retours ≥ 95 % (warn).

**Sorties.**

- Data docs HTML publiées sur le portail (:8082/quality/).
- Rapport `reports/quality_<ds>.json`.
- Métriques Prometheus.
- Code retour 1 si une règle bloquante échoue, ce qui stoppe la publication.

**Couverture : 13/13 tables Gold (100 %)**, plus 117 tests dbt sur Silver et Gold.

## 6.2 Anomalies du pack : quarantaine ou warn

Le profilage du pack a révélé des incohérences voulues par l'énoncé. Chacune a été traitée explicitement (ADR 0005) :

| Anomalie constatée | Volume | Traitement | Justification |
|---|---|---|---|
| Retour sur commande annulée | 3 009 | **Quarantaine** (bloquant) | Un retour sur une commande annulée n'a pas de sens financier : il fausserait le taux de retour. |
| Clé invalide ou orpheline (magasin, produit, commande inconnus) | 0 dans le pack | **Quarantaine** | Protège l'intégrité du schéma en étoile (démontré par l'incident B). |
| Produit retourné absent de la commande | 96 982 (99,99 %) | Warn `is_product_not_in_order` | Défaut systémique du générateur. Mis en quarantaine, il viderait la table. |
| Retour daté avant la commande | 48 324 (~50 %) | Warn `is_return_before_order` | Même raison. Le retour est daté à sa date propre. |
| Commande sans lignes | 67 689 (dont 55 517 « delivered ») | Warn `has_no_lines` | Conservée au grain commande, exclue du panier moyen. |
| Région client NULL | 100 | Warn | Les autres attributs restent exploitables. |

**Principe.** On bloque ce qui rend un indicateur **faux**. On signale ce qui est **connu et documenté** côté source, pour ne pas jeter 99 % d'une table. Les warns sont suivis dans les data docs et dans Grafana (`neoretail_quality_warnings`).

## 6.3 Gouvernance, catalogue et lineage

- **Catalogue et lineage.** `dbt docs` publié sur :8082 donne la description de chaque modèle et colonne, plus le **graphe de lineage** de la source Bronze jusqu'à la table Gold. Le lineage de ligne est porté par `_source`, `_ingested_at`, `_kafka_partition/offset` et le *time travel* Delta (borné par la purge RGPD).
- **Dictionnaire de données** (`docs/data_dictionary.md`). Il est **généré** à partir des descriptions dbt, des contrats et des types réels. La CI échoue s'il n'est pas à jour.
- **Metastore.** Le catalogue est dbt (`manifest.json` et `catalog.json`) avec les métadonnées Delta. Il n'y a pas de Hive Metastore ni d'Unity Catalog : c'est une limite assumée (§ 12).

**Position retenue.** À l'échelle du projet, le couple *journal Delta + dbt docs* joue le rôle de metastore et de catalogue : le schéma de chaque table Bronze est porté par son journal Delta, et celui de Silver/Gold par le `catalog.json` de dbt, avec descriptions, tests et lineage. En production multi-équipes, un catalogue dédié (Unity Catalog, AWS Glue ou OpenMetadata) deviendrait nécessaire pour les droits par table, la recherche et la propriété des données (§ 12.3).

# 7. Sécurité et RGPD

## 7.1 Données personnelles

| Donnée | Où | Traitement |
|---|---|---|
| `customer_id` | clients, commandes, ventes, retours, CDC, clickstream | **Pseudonymisé dès l'ingestion** par HMAC-SHA256 salé (`customer_id_hash`). Le hash est déterministe, donc les jointures restent possibles, mais il n'est pas réversible sans le sel. La colonne d'origine est supprimée. |
| `email_pseudo`, `phone_pseudo` | clients | Déjà pseudonymisés dans le pack, **supprimés** (minimisation : aucun usage analytique). |
| `customer_key` source | clients | Supprimé : il est remplacé par la clé de substitution Gold. |
| Région, segment, date d'inscription, consentement marketing | `dim_customer` | Conservés : ce sont des attributs non directement identifiants, nécessaires à l'analyse. |

**Garde-fous.**

- Les contrats Gold listent des `forbidden_columns`. Une table qui exposerait `customer_id`, `email` ou `phone` **échoue la qualité** et n'est pas publiée.
- Le test `test_pseudo.py` vérifie le déterminisme, la non-réversibilité, la gestion des valeurs nulles et l'effet du sel.

**Droits des personnes.**

- **Effacement (art. 17).** Le flux CDC contient 986 suppressions, soit 985 clients. Elles sont appliquées à chaque run :
    - la tâche `rgpd_erasure` (`src/neoretail/rgpd.py`) supprime le client du référentiel Bronze et retire ses mises à jour CDC (seule la trace de suppression reste, sans attributs : elle sert de liste d'opposition) ;
    - ses transactions (commandes, ventes, clickstream) sont **conservées mais anonymisées** (`customer_id_hash` à NULL, membre UNKNOWN en Gold) : les montants et les KPI ne changent pas ;
    - un `VACUUM` supprime physiquement les anciennes versions des fichiers. Le time travel vers les données effacées devient impossible (testé). Pour le clickstream, écrit en continu par le consumer, la rétention est d'une heure : l'effacement physique y est effectif au passage suivant, sous 24 h ;
    - Silver applique aussi l'effacement (macro dbt `forget_erased`), et le test dbt `assert_rgpd_erasure_applied` vérifie qu'aucun client effacé ne subsiste en Silver ni en Gold.
- **Durées de conservation retenues** : données clients pseudonymisées conservées **3 ans après le dernier achat** (recommandation de la CNIL pour les clients et prospects), puis purgées ; clickstream brut en Bronze **13 mois** ; pièces comptables (ventes, écritures ERP) **10 ans** (obligation légale) ; les agrégats Gold sans donnée personnelle sont conservés sans limite. Les finalités, bases légales, durées et écarts sont consignés dans le **registre des traitements** (`docs/registre_traitements.md`).
- **Consentement.** `consent_marketing` est exposé dans `dim_customer` pour filtrer les usages marketing.

## 7.2 Sécurité de la plateforme

- **Secrets.**
    - Ils sont dans `.env` (jamais commité ; `.env.sample` contient des valeurs `change-me`) : mots de passe Postgres, MinIO, Airflow, Grafana et **sel HMAC**.
    - En production, ils iraient dans un coffre (Vault, AWS Secrets Manager…) injecté au runtime. La rotation du sel imposerait de recalculer les hash : c'est une procédure à prévoir.
- **Moindre privilège.**
    - Metabase se connecte à `serving` avec le rôle **`bi_reader`** : `USAGE` et `SELECT` sur le seul schéma `gold`, sans écriture ni `CREATE` (vérifié par `has_table_privilege`).
    - Les comptes techniques (Airflow, MinIO) sont distincts.
- **Isolation réseau.**
    - Un réseau Docker dédié ; seuls les ports d'interface sont publiés sur l'hôte.
    - En production : sous-réseaux privés, TLS sur S3, Kafka et Postgres, et SSO sur les interfaces.
- **Traçabilité.**
    - Logs Airflow par tâche.
    - Historique Delta : qui a écrit quoi, et quand.
    - Runs MLflow.
    - Journal des alertes (`data/alerts/alerts.jsonl`).
- **Supply chain.**
    - Images épinglées par version ; MinIO et aws-cli par digest. Un test fait échouer la CI si une image externe flotte sur `latest`.
    - Ruff épinglé, dépendances Python figées dans `requirements*.txt`.
    - Prochaine étape : un scan de vulnérabilités des images (Trivy) dans la CI.

# 8. SLO, observabilité et exploitation

## 8.1 Chaîne de métriques

![Chaîne d'observabilité](img/observabilite.png){width=92%}

Trois sources alimentent Prometheus :

- le **consumer**, sur `:8000/metrics` : débit, DLQ, latence, lag, erreurs d'écriture ;
- **Airflow**, via StatsD puis `statsd-exporter` : état des tâches ;
- les **jobs batch** (qualité, SLO batch, entraînement), qui poussent leurs SLI dans un **Pushgateway**. L'envoi est non bloquant : une panne d'observabilité ne fait jamais échouer un pipeline.

Des *recording rules* `slo:*` calculent les SLI. Grafana affiche le dashboard « NeoRetail — SLO & alerting » et évalue **11 règles d'alerte provisionnées par code**. Les notifications partent par webhook vers `alert-sink`, qui simule une astreinte (PagerDuty ou Slack en production).

## 8.2 SLO et mesures

| # | SLO | Cible | Mesuré | Alerte |
|---|---|---|---|---|
| 1 | Fraîcheur Gold | < 26 h, Gold J-1 à 06:00 | 0,1 h | `GoldDataStale`, `AirflowTaskFailed` |
| 2 | Latence streaming p95 | < 60 s | 10,9 s | `ClickstreamLatencyHigh`, `…LagHigh` |
| 3 | Complétude (bloquante / retours) | ≥ 99 % / ≥ 95 % | 100 % / 96,99 % | `CompletenessBelowTarget` |
| 4 | Règles qualité bloquantes, couverture | 100 %, > 80 % | 100 %, 100 % | `QualityBlockingRulesFailed` |
| 5 | Disponibilité du consumer | ≥ 99 % | 96,3 % ❌ | `ClickstreamConsumerDown` |
| 6 | Part DLQ | < 2 % | 0,49 % | `ClickstreamDLQRatioHigh` |
| ML | MAPE du forecast | < 15 % et < naïf | 4,79 % | `ForecastModelNotPromoted` |

**Le SLO 5 est volontairement en échec** sur la fenêtre de mesure. Le consumer a été arrêté plusieurs fois pour répéter l'incident A : le budget d'erreur consommé est donc visible dans Grafana. C'est le comportement attendu d'un SLO qui mesure réellement. `make slo` produit le rapport de mesures.

## 8.3 Incident A — panne du consumer pendant un pic

**Scénario.**

- `make incident-stream` arrête le consumer et renvoie 60 000 événements en 30 s.
- **Détection** : `ClickstreamConsumerDown` FIRING en ~1 min 30.
- **Reprise** : `make recover-stream`. Le lag passe de 60 000 à 0 en ~20 s ; l'alerte est RESOLVED en moins d'une minute.

**Ce que la démo prouve.**

- Aucune perte : les messages attendaient dans Kafka.
- Les 59 688 doublons d'at-least-once sont absorbés en Silver : `fct_web_funnel_daily` reste à 9 120 lignes.

## 8.4 Incident B — livraison quotidienne corrompue

**Scénario.**

- `make incident-batch` corrompt 30 % des ventes magasin du 31/08 (257 sur 841 référencent un magasin `S9999` inconnu).
- `dbt_build` réussit et isole les lignes fautives en quarantaine (`unknown_store`).
- `quality_checks` **échoue** : complétude de 69,4 %, inférieure au seuil de 99 %.
- La publication n'est pas exécutée : **Metabase garde le Gold validé de la veille**.
- `CompletenessBelowTarget` et `QualityBlockingRulesFailed` passent en FIRING en ~40 s.

**Reprise.** `make recover-batch` rejoue le jour en ~1 min 15. Le `replaceWhere` réécrit la partition depuis la source saine. Résultat : 500 000 ventes exactes, aucun doublon, alertes RESOLVED.

**Leçon tirée.** La complétude mesurée sur tout l'historique masquait l'incident : 257 lignes ne pèsent que 0,05 %. Elle est donc mesurée **par jour traité**.

Le runbook complet (`docs/incident_runbook.md`) décrit aussi les incidents non scriptés : fraîcheur, MinIO indisponible, modèle dégradé, Gold périmé.

# 9. Restitution BI

Le dashboard **« NeoRetail — Pilotage »** (Metabase) est **provisionné par code** (`make bi-setup` : script idempotent sur l'API REST, ADR 0008). Il est donc reproductible après `make clean` et versionné dans Git.

Il lit uniquement `serving.gold` avec le rôle `bi_reader`. Il est en français : `11 127 071 €`.

| KPI | Définition (couche sémantique) | Valeur sur 30 jours |
|---|---|---|
| CA par canal (magasin, web, mobile, marketplace), mensuel empilé | Σ `net_amount` des ventes et des commandes non annulées | 11,1 M€ |
| Panier moyen par canal | CA / nombre de commandes ou de tickets (hors commandes sans lignes) | 318 € en ligne |
| Taux de retour | Montant retourné / CA en ligne (hors quarantaine) | 3,3 % |
| Conversion web | Achats / vues produit (par mois et par device) | 24,7 % |
| Prévision vs réel | Unités prévues P50 et intervalle P10–P90, comparées au réel | MAPE backtest 4,6 % |

**Choix de la conversion.** Les sessions du pack sont incohérentes : une même session s'étale sur plusieurs mois et mélange plusieurs clients. Le taux est donc défini au niveau événement (achats / vues produit) plutôt qu'au niveau session. Ce choix est documenté dans le dictionnaire.

![Dashboard « NeoRetail — Pilotage » (Metabase, données du pack)](img/dashboard.png){width=78%}

# 10. Machine learning : prévision de la demande

**Cas d'usage** (ADR 0006). Prévoir les **unités vendues par catégorie et par jour, tous canaux confondus**, à J+1..J+7. L'objectif est d'anticiper les approvisionnements, en remplacement du KPI rupture, faute de stocks.

Le forecast a été préféré au churn : le pack n'a ni historique d'abonnement ni signal de départ fiable, et les retours sont trop bruités (99,99 % de produits hors commande).

**Pipeline.**

- **Features** (`ml/features.py`) : union de `fct_sales` et `fct_order_lines` (commandes non annulées) sur une grille complète catégorie × jour ; décalages J-1, J-7, J-14 ; moyennes glissantes 7 et 28 jours (décalées pour éviter la fuite) ; calendrier ; catégorie.
- **Modèle** : `HistGradientBoostingRegressor` régularisé (profondeur 2, 200 observations minimum par feuille, L2) et deux modèles quantiles **P10/P90** pour l'intervalle.
- **Évaluation** : split temporel sur les 28 derniers jours, comparé à deux baselines (naïf J-7 et moyenne mobile 28 jours).
- **Gate de promotion** : MAPE < 15 % **et** inférieure au naïf **et** ≤ meilleure baseline + 0,5 pt. Le modèle n'est enregistré dans le registry MLflow (`neoretail_demand_forecast`) que s'il passe ce gate.
- **Inférence batch** : `predict_batch.py --as-of` produit `gold.forecast_demand` (une origine par run, réécriture idempotente), publié dans `serving`.

**Résultats.**

| Modèle | MAPE test |
|---|---|
| Naïf J-7 | 6,89 % |
| Moyenne mobile 28 j | 4,81 % |
| **HGB régularisé (promu)** | **4,79 %** |

Backtest de l'inférence du 25 au 31/08 : MAPE 4,6 %, couverture P10–P90 de 76 %.

**Absence de saisonnalité.** Les diagnostics loggés dans MLflow montrent des ventes **uniformes** par heure, jour de semaine et mois : ANOVA non significative, autocorrélation hebdomadaire nulle. La demande est donc un bruit autour d'un niveau par catégorie.

- La MAPE < 15 % s'obtient en estimant correctement ce niveau. Le gain sur une moyenne mobile reste marginal (0,02 pt) : c'est attendu sur ces données, et nous le présentons comme tel.
- Le premier modèle, non régularisé, faisait **moins bien** que la moyenne mobile (5,3 %). C'est pourquoi le gate exige de battre la meilleure baseline.
- Sur données réelles saisonnières, le même pipeline exploiterait les variables calendaires.

# 11. Choix techniques motivés (synthèse des ADR)

| ADR | Décision | Alternatives écartées | Raison principale |
|---|---|---|---|
| 0001 | Lakehouse **Delta Lake sur MinIO**, écrit avec delta-rs (sans Spark) | Parquet nu ; Iceberg ; Spark + Delta | ACID, `replaceWhere` et *time travel* sans JVM. MinIO = S3 local, portable vers S3, ADLS ou GCS. |
| 0002 | **dbt sur DuckDB**, Gold publié dans **Postgres** pour la BI | Spark SQL ; dbt-postgres sur tout | SQL versionné, tests et docs intégrés, exécution en secondes en local et en CI. Postgres sert la concurrence en lecture de Metabase. |
| 0003 | **Redpanda** + consumer Python **at-least-once**, dédoublonnage en Silver | Kafka + ZooKeeper ; Spark Streaming ; exactly-once | API Kafka, binaire léger. Commit après écriture : pas de perte, idempotence portée en aval. Micro-batchs de 5 000 messages ou 10 s. |
| 0004 | Pack : **chargement historique unique + incrémental quotidien** ; HMAC sur `customer_id` partout | Rejouer 600 jours dans Airflow | 3,37 M lignes en 10 s au lieu de ~15 h de backfill. Partition = date métier. |
| 0005 | Anomalies : **quarantaine** si l'indicateur devient faux, **warn** si c'est un défaut connu de la source | Tout bloquer ; tout laisser passer | Ne pas jeter 99 % d'une table tout en protégeant les KPI. |
| 0006 | **Forecast omnicanal** catégorie × jour, HGB + P10/P90, gate contre les baselines | Churn ; forecast par magasin × produit | Signal exploitable dans le pack, intervalle utile au métier, gate honnête. |
| 0007 | **Prometheus + Grafana**, Pushgateway pour les SLI batch, alerting par webhook simulé | Alertmanager seul ; logs uniquement | SLO mesurables, alertes provisionnées par code, démontrables en soutenance. |
| 0008 | **Metabase provisionné par code** (API), lecture seule sur `serving` | Dashboard créé à la main ; Superset | Reproductible après `make clean`, versionné, moindre privilège. |

**Correspondance cloud** (architecture agnostique) :

| Composant local | AWS | Azure | GCP |
|---|---|---|---|
| MinIO | S3 | ADLS Gen2 | GCS |
| Redpanda | MSK | Event Hubs (API Kafka) | Managed Kafka |
| Airflow | MWAA | Data Factory / Astronomer | Cloud Composer |
| DuckDB | Athena / Redshift | Synapse / Fabric | BigQuery |
| Postgres `serving` | RDS | Azure Database for PostgreSQL | Cloud SQL |
| MLflow | SageMaker / Databricks | Azure ML | Vertex AI |
| Prometheus / Grafana | Managed Prometheus / Grafana | Azure Monitor | Cloud Monitoring |

# 12. Limites, dette technique et perspectives

## 12.1 Limites du pack de données

- **Incohérences relationnelles** sur les retours : 99,99 % portent sur un produit absent de la commande, ~50 % sont datés avant la commande. 67 689 commandes n'ont aucune ligne. Les taux de retour par produit sont donc peu interprétables.
- **Sessions clickstream incohérentes** (plusieurs mois, plusieurs clients par session) : pas d'analyse de parcours ni de conversion par session.
- **Aucune saisonnalité** : le forecast ne peut pas démontrer de gain important sur une baseline (§ 10).
- **Écritures ERP sur une seule date, CDC sur un seul timestamp** : 10 679 clients ont des mises à jour multiples non ordonnables. L'historisation SCD2 serait donc arbitraire.
- **Pas de stocks** : le KPI rupture est abandonné.

## 12.2 Dette technique

| Dette | Risque | Remédiation prévue |
|---|---|---|
| DuckDB = un seul écrivain (`max_active_runs = 1`) | Pas de parallélisme des runs, verrou si deux tâches dbt se chevauchent (rencontré pendant l'incident B) | Silver et Gold en Delta (dbt-spark ou dbt-duckdb + écriture Delta), ou entrepôt managé |
| Dimensions en SCD1, CDC ingéré mais non appliqué | Pas d'historique des attributs clients | Snapshot dbt (SCD2) avec un ordre de séquence fiable |
| Durées de conservation non appliquées automatiquement | Conservation excessive (registre, § 7.1) | Tâche Airflow mensuelle de purge par partition `_partition_date` |
| Images épinglées par digest, sans miroir interne | Un digest retiré du registre bloquerait le build | Miroir de registre interne |
| Mono-nœud, LocalExecutor | Pas de haute disponibilité | CeleryExecutor ou KubernetesExecutor, services managés |
| Secrets dans `.env` | Fuite si mauvaise manipulation | Coffre de secrets, rotation |

## 12.3 Perspectives

1. **Passage à l'échelle.** Spark ou Trino sur Delta pour Silver et Gold ; Kafka Connect ou Spark Structured Streaming au-delà de ~50 k évts/s ; Airflow sur Kubernetes.
2. **Catalogue d'entreprise** (Unity Catalog, DataHub ou OpenMetadata). Il apporterait le lineage de colonne, la propriété des données et la classification automatique des PII.
3. **Features temps réel** à partir du clickstream (recommandation, détection d'abandon de panier).
4. **Data contracts côté producteur**, validés dès la DLQ (schema registry Avro ou Protobuf).
5. **FinOps** : chiffrer le coût d'un déploiement cloud du socle (calcul, stockage objet, services managés) avant toute mise en production.

# 13. Bilan de l'équipe

**Livrables.**

| Livrable | État | Où |
|---|---|---|
| L1 Dossier d'architecture | Ce document | `make dossier` |
| L2 Dépôt Git | CI GitHub Actions verte (lint, 34 tests, pipeline de bout en bout, dbt, qualité, images) | `github.com/SgLgE/neoretail` |
| L3 Pipelines | DAG batch (9 sources), topic Kafka + consumer → Bronze, dbt `stg_` / `int_` / `dim_` / `fct_` | `dags/`, `streaming/`, `dbt/` |
| L4 Qualité | Contrats YAML, Great Expectations, data docs ; 13/13 tables Gold couvertes | `quality/`, portail :8082 |
| L5 ML | Forecast suivi dans MLflow, gate de promotion, inférence batch | `ml/` |
| L6 Dashboard | 5 KPI dans Metabase, provisionné par script | `bi/` |
| L7 Observabilité | 6 SLO + 1 SLO ML, 11 alertes Grafana, alerting simulé par webhook | `infra/`, `docs/slo.md` |
| L8 Soutenance | Démo `make demo` et 2 incidents scriptés avec reprise | `docs/incident_runbook.md` |
| Post-mortem | 1 page, 3 risques | `docs/dossier/postmortem.pdf` |

**Résultats mesurés.** Installation complète en 18 min 18 depuis zéro ; 0 perte et 0 doublon en Gold au contrôle de bout en bout ; MAPE du forecast de 4,79 % (naïf J-7 : 6,89 %) ; latence streaming p95 de 10,9 s.

**Difficultés rencontrées** (détaillées dans le post-mortem) : images MinIO retirées de deux registres, port 5000 occupé par AirPlay, mise en veille du poste qui gèle Docker, incohérences massives du pack, complétude globale qui masquait l'incident B, verrou DuckDB pendant une reprise. Une première version de la plateforme, construite sur un générateur de données maison, a été adaptée à l'arrivée du pack (ADR 0004).

**Non réalisé** : SCD de type 2 sur `dim_customer`, purge automatique selon les durées de conservation, scan de vulnérabilités des images (§ 12.2).

Les retours personnels de chaque membre sont recueillis dans `docs/dossier/retours_personnels.md` ; `make dossier` les ajoute en annexe de ce document dès qu'ils sont remplis.

**Correspondance avec les blocs de compétences RNCP38919** (intitulés repris du sujet, page 4)

| Bloc | Éléments du projet |
|---|---|
| BC01 — Concevoir des architectures de données | Ce dossier ; zones Bronze/Silver/Gold (§ 2) ; architecture physique (§ 4) ; modèle en étoile (§ 5) ; catalogue (§ 6.3) ; sécurité et RGPD (§ 7) ; ADR (§ 11) |
| BC02 — Développer/industrialiser des pipelines | Airflow et Kafka (§ 3), dbt, tests, reprise (§ 8.3–8.4), packaging Docker (§ 4), CI/CD (§ 1.4), pipeline ML (§ 10) |
| BC03 — Gouvernance/qualité/sécurité des données | Great Expectations et data contracts (§ 6.1–6.2), lineage (§ 6.3), rôles et accès, registre des traitements (§ 7) |
| BC04 — Pilotage & communication | KPI (§ 9), SLO (§ 8), documentation (portail, dictionnaire), gestion des risques (post-mortem) et dette technique (§ 12) |


**Annexes dans le dépôt** : `docs/adr/` (8 ADR), `docs/slo.md`, `docs/incident_runbook.md`, `docs/data_dictionary.md`, `quality/contracts/`, README (démarrage rapide, démo de soutenance) et portail de documentation (`make docs`, :8082).
