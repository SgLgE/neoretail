"""Écriture Delta Lake idempotente dans les zones Bronze/Silver/Gold."""
from __future__ import annotations

from datetime import UTC, datetime

import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from neoretail.config import settings


def add_ingestion_metadata(df: pd.DataFrame, source: str) -> pd.DataFrame:
    """Colonnes techniques de traçabilité (lineage) ajoutées à chaque ligne Bronze."""
    out = df.copy()
    out["_source"] = source
    out["_ingested_at"] = datetime.now(UTC).isoformat()
    return out


def _to_arrow(df: pd.DataFrame) -> pa.Table:
    return pa.Table.from_pandas(df, preserve_index=False)


def write_partition(df: pd.DataFrame, zone: str, table: str, partition_col: str, partition_value: str) -> int:
    """Écrase UNIQUEMENT la partition `partition_col = partition_value`.

    -> Idempotent : rejouer le même jour (retry Airflow, backfill) ne crée pas de doublons.
    """
    write_deltalake(
        settings.table_uri(zone, table),
        _to_arrow(df),
        mode="overwrite",
        partition_by=[partition_col],
        predicate=f"{partition_col} = '{partition_value}'",
        storage_options=settings.storage_options,
        schema_mode="merge",
    )
    return len(df)


def overwrite_table(df: pd.DataFrame, zone: str, table: str, partition_by: list[str]) -> int:
    """Remplace toute la table (chargement historique) : idempotent, schéma remplacé.

    Delta garde les versions précédentes (time travel) : un chargement raté se corrige par un rejeu.
    """
    write_deltalake(
        settings.table_uri(zone, table),
        _to_arrow(df),
        mode="overwrite",
        partition_by=partition_by,
        storage_options=settings.storage_options,
        schema_mode="overwrite",
    )
    return len(df)


def append(df: pd.DataFrame, zone: str, table: str, partition_by: list[str] | None = None) -> int:
    """Ajout simple (utilisé par le consumer streaming, dédoublonnage fait en Silver)."""
    write_deltalake(
        settings.table_uri(zone, table),
        _to_arrow(df),
        mode="append",
        partition_by=partition_by,
        storage_options=settings.storage_options,
        schema_mode="merge",
    )
    return len(df)


def read_table(zone: str, table: str) -> pd.DataFrame:
    dt = DeltaTable(settings.table_uri(zone, table), storage_options=settings.storage_options)
    return dt.to_pandas()
