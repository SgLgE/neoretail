# Organisation de l'équipe (4 personnes)

La répartition est alignée sur le barème (100 pts). Chacun est **propriétaire** de son périmètre, c'est-à-dire qu'il code, documente et présente sa partie. Tout le monde relit les PR des autres, avec au moins 1 review avant de merger sur `main`.

| | Membre (répartition retenue, à valider par l'équipe) | Rôle | Périmètre (dossiers) | Barème |
|---|---|---|---|---|
| **A** | Hadrien Lennon | Architecte / DevOps | `infra/`, `docker-compose.yml`, CI, dossier d'architecture (`docs/dossier/`), ADR, sécurité et RGPD, observabilité | 15 + 10 = 25 |
| **B** | Enzo Michon | Ingestion | `dags/`, `src/neoretail/`, `streaming/` | 12 + 12 = 24 |
| **C** | Benoit Rousseau | Analytics engineer | `dbt/`, `quality/`, dictionnaire de données | 14 + 10 = 24 |
| **D** | Ahmed Sfaxi | Data scientist / MLOps et BI | `ml/`, `bi/` (publication serving, dashboard Metabase), `scripts/make_pack_sample.py` | 14 + 8 = 22 |

Encadrant : **Foued Derraz**. La soutenance (5 pts), le dossier PDF et le post-mortem se font à 4.

**Soutenance** : Hadrien (contexte, architecture, sécurité/RGPD, conclusion SLO + post-mortem) · Enzo (ingestion batch/streaming, incident A) · Benoit (Gold, qualité, incident B) · Ahmed (forecast MLflow, dashboard Metabase).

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

- [x] **MAPE < 15 %** : 4,79 % sur le pack (naïf J-7 : 6,89 %), ADR 0006.
- [ ] **SCD2** sur `dim_customer` à partir du CDC (bonus ; CDC ingéré mais horodatage unique dans le pack).
- [x] **Incidents simulés** A (consumer) et B (livraison corrompue) : `docs/incident_runbook.md`.
- [x] **Dashboard Metabase** sur `serving` avec `bi_reader` : `make bi-setup`.
- [x] **Dossier d'architecture PDF** (L1) et **post-mortem** : `make dossier` ; reste les TODO surlignés.
- [ ] Inviter l'enseignant (Foued Derraz) sur le dépôt `github.com/SgLgE/neoretail`.

## Conventions

- Branches `feat/<périmètre>-<sujet>`, PR vers `main`, CI verte obligatoire.
- Commits en français ou en anglais, mais toujours dans la même langue.
- Une décision d'architecture = un ADR court dans `docs/adr/`.
