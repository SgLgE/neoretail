# Dossier d'architecture — brouillon (livrable L1, responsable : A)

> À transformer en PDF pour le rendu. Plan proposé ci-dessous ; les schémas sont à redessiner proprement (draw.io ou Excalidraw).

## 1. Contexte et objectifs métier
## 2. Architecture logique

```mermaid
flowchart LR
  subgraph Sources
    POS[POS CSV] ; RET[Retours CSV] ; INV[Stock CSV] ; REF[Référentiels]
    WEB[Clickstream web]
  end
  subgraph Ingestion
    AF[Airflow DAG batch]
    K[(Redpanda / Kafka)] --> C[Consumer Python]
  end
  subgraph Lakehouse [MinIO — Delta Lake]
    B[(Bronze)]
  end
  subgraph Warehouse [dbt + DuckDB]
    S[(Silver stg_/int_)] --> G[(Gold dim_/fct_/kpi_)]
  end
  POS & RET & INV & REF --> AF --> B
  WEB --> K
  C --> B --> S
  G --> GE{{Great Expectations}}
  G --> PG[(Postgres serving)] --> MB[Metabase]
  G --> ML[Forecast + MLflow] --> G
  C -. métriques .-> P[Prometheus] --> GR[Grafana]
```

## 3. Architecture physique (conteneurs, ports, volumes) — voir `docker-compose.yml`
## 4. Flux de données et zones (Bronze / Silver / Gold)
## 5. Modèle analytique (étoile, bus matrix) — voir `data_dictionary.md`
## 6. Qualité et gouvernance (contracts, GE, lineage)
## 7. Sécurité et RGPD (pseudonymisation, RBAC, secrets, journalisation)
## 8. SLO et observabilité — voir `slo.md`
## 9. Choix techniques motivés — voir `adr/`
## 10. Risques, dette technique, perspectives
