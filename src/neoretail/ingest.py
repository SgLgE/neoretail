"""Tâches d'ingestion batch : fichiers bruts -> Bronze (Delta), une partition par jour.

Appelées par le DAG Airflow, mais exécutables seules (tests, debug) :
    python -m neoretail.ingest pos_sales 2026-09-01
"""
from __future__ import annotations

import os
import sys

import pandas as pd

from neoretail.config import settings
from neoretail.lake import add_ingestion_metadata, write_partition
from neoretail.pseudo import pseudonymize_columns

# Colonnes personnelles à pseudonymiser dès l'entrée en Bronze (minimisation RGPD)
PII_COLUMNS = {"customers": ["email", "phone", "last_name"]}
# Colonnes directement identifiantes supprimées (non nécessaires aux usages)
DROP_COLUMNS = {"customers": ["first_name"]}

# source -> (chemin du fichier brut, fichier daté ?)
SOURCES = {
    "pos_sales": ("pos_sales/pos_sales_{ds}.csv", True),
    "returns": ("returns/returns_{ds}.csv", True),
    "inventory": ("inventory/inventory_{ds}.csv", True),
    "products": ("products.csv", False),
    "customers": ("customers.csv", False),
    "stores": ("stores.csv", False),
}


class SourceFileMissing(FileNotFoundError):
    """Levée quand le fichier du jour n'est pas encore arrivé (Airflow retentera)."""


def ingest(source: str, ds: str) -> int:
    if source not in SOURCES:
        raise ValueError(f"Source inconnue : {source}")
    pattern, _dated = SOURCES[source]
    path = os.path.join(settings.raw_dir, pattern.format(ds=ds))
    if not os.path.exists(path):
        raise SourceFileMissing(path)

    # Bronze = données brutes : on lit tout en string pour ne rien perdre au typage
    df = pd.read_csv(path, dtype=str, keep_default_na=False, na_values=[""])

    df = df.drop(columns=[c for c in DROP_COLUMNS.get(source, []) if c in df.columns])
    df = pseudonymize_columns(df, PII_COLUMNS.get(source, []))
    df = add_ingestion_metadata(df, source=os.path.basename(path), ingest_date=ds)

    return write_partition(df, zone="bronze", table=source, partition_col="_ingest_date", partition_value=ds)


if __name__ == "__main__":
    src, day = sys.argv[1], sys.argv[2]
    print(f"{src} {day}: {ingest(src, day)} lignes écrites en bronze")
