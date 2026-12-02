# Organisation de l'équipe (4 personnes)

La répartition est alignée sur le barème (100 pts). Chacun est **propriétaire** de son périmètre, c'est-à-dire qu'il code, documente et présente sa partie. Tout le monde relit les PR des autres, avec au moins 1 review avant de merger sur `main`.

| | Rôle | Périmètre (dossiers) | Barème |
|---|---|---|---|
| **A** | Architecte / DevOps | `infra/`, `docker-compose.yml`, CI, dossier d'architecture (`docs/dossier/`), ADR, sécurité et RGPD, observabilité | 15 + 10 = 25 |
| **B** | Ingestion | `dags/`, `src/neoretail/`, `streaming/` | 12 + 12 = 24 |
| **C** | Analytics engineer | `dbt/`, `quality/`, `bi/` | 14 + 10 + 8 = 32 |
| **D** | Data scientist / MLOps | `ml/`, `scripts/make_pack_sample.py`, appui BI (forecast vs réalisé) | 14 (+ appui) |

La soutenance (5 pts), le dossier PDF et le post-mortem se font à 4.

## Planning

| Sem. | Jalons | A | B | C | D |
|---|---|---|---|---|---|
| S0 | Cadrage, archi V1 | Lancer `make up` sur les 4 PC, schéma d'archi V1, ADR 1–3 | Revue DAG batch | Revue du modèle en étoile, bus matrix | Revue du générateur, choix du KPI ML |
| S1 | Batch → Bronze | Secrets et `.env`, rôles Postgres | DAG v1 : 6 sources, backfill, reprise testée | stg_ pour POS et référentiels | Enrichir le générateur (promos, prix) |
| S2 | Streaming → Bronze | Prometheus : consumer et Redpanda | Consumer : DLQ, test de crash et reprise | stg_clickstream, fct_web_sessions | Features web pour le ML |
| S3 | Silver / Gold | Lineage dbt docs publié | Late data, schéma versionné (`schema_version`) | dims et facts, **SCD2** `dim_product` / `dim_customer` (snapshots dbt) | Dataset d'entraînement |
| S4 | Qualité | Alertes Grafana sur le résultat GE | Tests d'idempotence | Contrats et GE > 80 % de Gold, data docs publiées | Tests de dérive de données |
| S5 | ML | Image ML et reproductibilité | Appui | Semantic layer (`kpi_daily`) | Baseline, puis modèle avec **MAPE < 15 %** et registry MLflow |
| S6 | BI | SLO mesurés (`docs/slo.md`) | Tests d'acceptation SLA | Dashboards Metabase (3–5 KPI) | Dashboard forecast vs réalisé |
| S7–8 | Durcissement | Dossier PDF (L1), CI verte | Incident simulé et reprise (démo) | Dictionnaire de données final | Répétition de la soutenance, post-mortem |

## Points ouverts à traiter

- [ ] **MAPE < 15 %** : la baseline HGB est à ~18 % (la naïve J-7 à ~21 %). Pistes : plus d'historique (180 jours), features promo et prix, agrégats par store × catégorie, tuning.
- [ ] **SCD2** sur `dim_product` et `dim_customer` : utiliser les `snapshots/` dbt (strategy `check`). Le générateur doit alors produire des changements (prix, loyalty_tier).
- [ ] **Incident simulé** pour la démo : par exemple couper MinIO pendant le streaming, montrer l'alerte Grafana puis la reprise sans perte (at-least-once + dédoublonnage Silver). Côté batch, faire arriver un fichier POS en retard (retries).
- [ ] **Dashboards Metabase** : connecter Postgres `serving` avec l'utilisateur `bi_reader`.
- [ ] **Dossier d'architecture PDF** (L1) et **post-mortem** d'une page (3 risques + mitigations).
- [ ] Choisir le nom du dépôt Git et y inviter l'enseignant.

## Conventions

- Branches `feat/<périmètre>-<sujet>`, PR vers `main`, CI verte obligatoire.
- Commits en français ou en anglais, mais toujours dans la même langue.
- Une décision d'architecture = un ADR court dans `docs/adr/`.
