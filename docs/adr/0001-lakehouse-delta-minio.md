# ADR 0001 — Lakehouse Delta Lake sur MinIO, écrit avec `deltalake` (delta-rs)

- **Statut :** accepté (S0)
- **Contexte :** le sujet impose un lakehouse (Delta, Iceberg ou Hudi) avec des zones Bronze/Silver/Gold. Il doit tourner sur des laptops d'étudiants et rester cloud-agnostic.
- **Décision :**
  - Stockage objet : MinIO, compatible S3 (donc portable vers AWS S3, GCS ou Azure).
  - Format : Delta Lake.
  - Écriture de Bronze : `deltalake` (Python, moteur Rust), sans cluster Spark.
- **Conséquences :**
  - (+) Léger (pas de JVM) et transactions ACID.
  - (+) `replaceWhere` par partition, ce qui rend l'ingestion idempotente.
  - (+) Time travel possible pour l'audit.
  - (−) Pas de Spark : si la volumétrie grossit, il faudra passer à Spark Structured Streaming (le format Delta reste compatible).
- **Alternatives écartées :**
  - Iceberg : il demande un catalogue REST ou Hive en plus.
  - Spark : trop lourd en local.
