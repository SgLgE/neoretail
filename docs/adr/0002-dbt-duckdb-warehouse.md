# ADR 0002 — Transformations dbt sur DuckDB ; publication de Gold vers Postgres pour la BI

- **Statut :** accepté (S0)
- **Contexte :** dbt est imposé. Il faut un moteur SQL capable de lire le Delta de Bronze sans cluster.
- **Décision :**
  - `dbt-duckdb` lit Bronze via `delta_scan()` sur MinIO.
  - Silver (`stg_`, `int_`) et Gold (`dim_`, `fct_`, `kpi_`) sont matérialisées dans un fichier DuckDB par environnement. Ce fichier sert de catalogue et de metastore local, avec le lineage dans dbt docs.
  - Gold est copiée dans Postgres (`serving`, rôle `bi_reader` en lecture seule) pour Metabase.
- **Conséquences :**
  - (+) Très rapide en local et SQL standard.
  - (+) Tests dbt et lineage natifs.
  - (−) DuckDB n'accepte qu'un seul écrivain à la fois, d'où `max_active_runs=1` dans le DAG.
  - (−) Silver et Gold ne sont pas au format Delta. Évolution possible : export de Gold en Delta ou Parquet sur MinIO.
