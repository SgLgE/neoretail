-- Bases créées au premier démarrage de Postgres
CREATE DATABASE airflow;
CREATE DATABASE serving;   -- copie des tables Gold pour Metabase

-- RBAC : rôle lecture seule pour la BI (principe du moindre privilège)
\c serving
CREATE SCHEMA IF NOT EXISTS gold;
CREATE ROLE bi_reader LOGIN PASSWORD 'bi_reader_pwd';
GRANT USAGE ON SCHEMA gold TO bi_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA gold GRANT SELECT ON TABLES TO bi_reader;
