"""Simulation d'incidents pour la démo (soutenance L8). Voir docs/incident_runbook.md.

  corrupt-delivery : une livraison quotidienne corrompue arrive en Bronze. Une part des ventes magasin du jour
                     référence un magasin inconnu (ex. magasin ouvert dans la caisse mais absent du référentiel).
                     La partition Bronze du jour est réécrite (replaceWhere) : seule la partition `ds` est touchée.
  quarantine       : diagnostic, lignes en quarantaine du jour par source et motif.

La reprise ne passe PAS par ce script : on rejoue le DAG pour le jour concerné (`make recover-batch`). L'ingestion
réécrit la partition depuis la source saine, ce qui démontre l'idempotence (aucun doublon après reprise).

Usage (dans le conteneur Airflow) :
  python scripts/incident.py corrupt-delivery --ds 2026-08-31 --ratio 0.3
  python scripts/incident.py quarantine --ds 2026-08-31
"""
from __future__ import annotations

import argparse
import os

import numpy as np

from neoretail.config import settings
from neoretail.lake import write_partition

UNKNOWN_STORE = "S9999"


def corrupt_delivery(ds: str, ratio: float, seed: int = 42) -> None:
    from deltalake import DeltaTable

    dt = DeltaTable(settings.table_uri("bronze", "pos_sales"), storage_options=settings.storage_options)
    df = dt.to_pandas(partitions=[("_partition_date", "=", ds)])
    if df.empty:
        raise SystemExit(f"Aucune vente en Bronze pour {ds} : lancer d'abord le batch de ce jour.")
    rng = np.random.default_rng(seed)
    hit = rng.random(len(df)) < ratio
    df.loc[hit, "store_id"] = UNKNOWN_STORE
    write_partition(df, "bronze", "pos_sales", "_partition_date", ds)
    print(f"INCIDENT injecté : bronze.pos_sales[{ds}] : {hit.sum()} / {len(df)} ventes ({hit.mean():.0%}) "
          f"référencent le magasin inconnu {UNKNOWN_STORE}.")


def quarantine(ds: str) -> None:
    import duckdb

    warehouse = os.getenv("DUCKDB_PATH", "/opt/lake/warehouse_dev.duckdb")
    with duckdb.connect(warehouse, read_only=True) as con:
        rows = con.execute("select source_table, dq_issue, count(*) from silver.dq_quarantine "
                           "where cast(record_date as date) = cast(? as date) group by all order by 3 desc",
                           [ds]).fetchall()
    print(f"Quarantaine du {ds} :" if rows else f"Quarantaine du {ds} : vide")
    for source, issue, n in rows:
        print(f"  {source:<12} {issue:<28} {n:>7}")


def main() -> None:
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("corrupt-delivery")
    c.add_argument("--ds", required=True)
    c.add_argument("--ratio", type=float, default=0.3)
    q = sub.add_parser("quarantine")
    q.add_argument("--ds", required=True)
    args = ap.parse_args()
    if args.cmd == "corrupt-delivery":
        corrupt_delivery(args.ds, args.ratio)
    else:
        quarantine(args.ds)


if __name__ == "__main__":
    main()
