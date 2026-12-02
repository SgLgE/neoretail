"""Publie les tables Gold du warehouse DuckDB vers Postgres (base `serving`) pour Metabase.

Pourquoi : Metabase n'a pas de driver DuckDB officiel ; Postgres sert de couche de "serving" en lecture seule
(rôle bi_reader). Remplacement complet de chaque table = idempotent.

Usage : python publish_gold.py [--tables fct_sales kpi_daily ...]
"""
from __future__ import annotations

import argparse
import os

import duckdb
from sqlalchemy import create_engine, text

DEFAULT_TABLES = ["kpi_daily", "kpi_channel_daily", "fct_sales", "fct_order_lines", "fct_orders", "fct_returns",
                  "fct_web_funnel_daily", "dim_date", "dim_product", "dim_store", "dim_customer", "dim_channel",
                  "forecast_demand"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--warehouse", default=os.getenv("DUCKDB_PATH", "/opt/lake/warehouse_dev.duckdb"))
    ap.add_argument("--serving-url", default=os.getenv("SERVING_DB_URL"))
    ap.add_argument("--tables", nargs="*", default=DEFAULT_TABLES)
    args = ap.parse_args()

    engine = create_engine(args.serving_url)
    with duckdb.connect(args.warehouse, read_only=True) as con, engine.begin() as pg:
        pg.execute(text("create schema if not exists gold"))
        existing = {r[0] for r in con.sql(
            "select table_name from information_schema.tables where table_schema='gold'").fetchall()}
        for table in args.tables:
            if table not in existing:
                print(f"skip {table} (absente du warehouse)")
                continue
            df = con.sql(f"select * from gold.{table}").df()
            df.to_sql(table, pg, schema="gold", if_exists="replace", index=False, chunksize=10_000)
            print(f"gold.{table}: {len(df)} lignes publiées")


if __name__ == "__main__":
    main()
