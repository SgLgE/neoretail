"""Ingestion batch du pack de données -> Bronze (Delta), partitionné par date métier.

Deux modes, idempotents tous les deux :
  - historique : chaque fichier est lu une fois et la table Bronze est entièrement remplacée,
    partitionnée par date métier (une partition par jour). Rejouer = même résultat.
        python -m neoretail.ingest --history all
  - quotidien (DAG Airflow) : seules les lignes du jour `ds` sont extraites et la partition
    `_partition_date = ds` est réécrite (replaceWhere) -> démonstration de l'incrémental et de la reprise.
        python -m neoretail.ingest pos_sales 2026-08-31

Référentiels (clients, produits, magasins) : pas de date métier -> snapshot complet dans la partition du jour
(ou de PACK_END_DATE en mode historique). Silver ne lit que le dernier snapshot.

RGPD (minimisation + pseudonymisation dès Bronze, cf. docs/adr) :
  - customer_id -> customer_id_hash (HMAC-SHA256 salé) dans TOUTES les sources, avec la même fonction que le
    consumer streaming : les jointures clients restent possibles entre batch et clickstream ;
  - email_pseudo / phone_pseudo supprimés (aucun usage analytique) ;
  - customer_key supprimé : clé numérique alignée sur customer_id (C00000042 <-> 42), elle permettrait de
    retrouver l'identifiant d'origine et donc de contourner le hash.
"""
from __future__ import annotations

import argparse
import json
import math
import os
import re
from dataclasses import dataclass

import pandas as pd

from neoretail.config import settings
from neoretail.lake import add_ingestion_metadata, overwrite_table, write_partition
from neoretail.pseudo import pseudonymize_columns

PARTITION_COL = "_partition_date"
UNKNOWN_DATE = "unknown"  # date métier absente ou illisible : ligne conservée, isolée dans sa partition
_ISO_DAY = re.compile(r"^\d{4}-\d{2}-\d{2}$")


@dataclass(frozen=True)
class Source:
    path: str                                   # chemin relatif au pack (.csv.gz ou .jsonl.gz)
    date_col: str | None = None                 # date métier -> partition ; None = référentiel (snapshot)
    date_from: tuple[str, str, str] | None = None  # (source, clé de jointure, colonne date) si la date est ailleurs
    hash_cols: tuple[str, ...] = ()             # pseudonymisées : col -> col_hash
    drop_cols: tuple[str, ...] = ()             # supprimées (minimisation)

    @property
    def is_referential(self) -> bool:
        return self.date_col is None and self.date_from is None


SOURCES: dict[str, Source] = {
    # Référentiels
    "customers": Source("raw/customers/customers.csv.gz", hash_cols=("customer_id",),
                        drop_cols=("customer_key", "email_pseudo", "phone_pseudo")),
    "products": Source("raw/products/products.csv.gz"),
    "stores": Source("raw/stores/stores.csv.gz"),
    # Faits datés
    "orders": Source("raw/orders/orders.csv.gz", date_col="order_ts", hash_cols=("customer_id",)),
    # Les lignes de commande n'ont pas de date : elles prennent celle de leur commande
    "order_items": Source("raw/orders/order_items.csv.gz", date_from=("orders", "order_id", "order_ts")),
    "pos_sales": Source("raw/pos/pos_sales.csv.gz", date_col="sale_ts", hash_cols=("customer_id",)),
    "returns": Source("raw/returns/returns.csv.gz", date_col="return_ts"),
    "gl_entries": Source("raw/erp/gl_entries.csv.gz", date_col="posting_date"),
    "customer_updates": Source("cdc/customer_updates.jsonl.gz", date_col="change_ts", hash_cols=("customer_id",)),
}


class SourceFileMissing(FileNotFoundError):
    """Levée quand le fichier source est absent (pack non décompressé) : Airflow retentera."""


def _json_scalar_to_str(value: object) -> str | None:
    """Bronze = tout en texte, au même format que les CSV du pack (booléens en minuscules)."""
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, dict | list):
        return json.dumps(value)
    return str(value)


def read_source(source: str) -> pd.DataFrame:
    """Lit le fichier brut tel quel, toutes colonnes en texte (pas de perte au typage en Bronze)."""
    path = os.path.join(settings.pack_dir, SOURCES[source].path)
    if not os.path.exists(path):
        raise SourceFileMissing(path)
    if ".jsonl" in path:
        records = pd.read_json(path, lines=True, dtype=False, convert_dates=False)
        df = records.map(_json_scalar_to_str)
    else:
        df = pd.read_csv(path, dtype=str, keep_default_na=False, na_values=[""])
    return df.astype("string")


def _to_day(ts: pd.Series) -> pd.Series:
    """'2026-08-31T12:00:00' -> '2026-08-31' ; valeur absente ou illisible -> 'unknown'."""
    day = ts.str[:10]
    return day.where(day.str.match(_ISO_DAY).fillna(False), UNKNOWN_DATE).fillna(UNKNOWN_DATE)


def _business_day(source: str, df: pd.DataFrame) -> pd.Series:
    spec = SOURCES[source]
    if spec.date_col:
        return _to_day(df[spec.date_col])
    parent, key, col = spec.date_from
    lookup = read_source(parent)[[key, col]].drop_duplicates(key)
    days = df[[key]].merge(lookup, on=key, how="left")[col]
    return _to_day(days).set_axis(df.index)


def _prepare(source: str, df: pd.DataFrame) -> pd.DataFrame:
    spec = SOURCES[source]
    df = df.drop(columns=[c for c in spec.drop_cols if c in df.columns])
    df = pseudonymize_columns(df, list(spec.hash_cols))
    df = add_ingestion_metadata(df, source=os.path.basename(spec.path))
    return df.astype("string")


def ingest(source: str, ds: str) -> int:
    """Mode quotidien : réécrit uniquement la partition `ds` (0 ligne = partition vidée, pas d'erreur)."""
    if source not in SOURCES:
        raise ValueError(f"Source inconnue : {source}")
    df = read_source(source)
    if not SOURCES[source].is_referential:
        df = df[_business_day(source, df) == ds]
    df = _prepare(source, df)
    df[PARTITION_COL] = ds
    return write_partition(df, zone="bronze", table=source, partition_col=PARTITION_COL, partition_value=ds)


def ingest_history(source: str, as_of: str | None = None) -> int:
    """Mode historique : remplace toute la table Bronze, une partition par jour métier."""
    if source not in SOURCES:
        raise ValueError(f"Source inconnue : {source}")
    df = read_source(source)
    if SOURCES[source].is_referential:
        partition = pd.Series(as_of or settings.pack_end_date, index=df.index)
    else:
        partition = _business_day(source, df)
    df = _prepare(source, df)
    df[PARTITION_COL] = partition.astype("string")
    return overwrite_table(df, zone="bronze", table=source, partition_by=[PARTITION_COL])


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("source", help="nom de source, ou 'all'")
    ap.add_argument("ds", nargs="?", help="jour à charger (mode quotidien), AAAA-MM-JJ")
    ap.add_argument("--history", action="store_true", help="chargement historique complet")
    ap.add_argument("--as-of", help="date de snapshot des référentiels (mode historique)")
    args = ap.parse_args(argv)

    sources = list(SOURCES) if args.source == "all" else [args.source]
    if not args.history and not args.ds:
        ap.error("ds est obligatoire hors mode --history")
    for src in sources:
        if args.history:
            print(f"{src} (historique) : {ingest_history(src, args.as_of)} lignes écrites en bronze")
        else:
            print(f"{src} {args.ds} : {ingest(src, args.ds)} lignes écrites en bronze")


if __name__ == "__main__":
    main()
