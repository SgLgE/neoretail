"""Ingestion du pack -> Bronze : idempotence (quotidien et historique), partitionnement, RGPD.

S'appuie sur l'échantillon versionné tests/fixtures/pack_sample (scripts/make_pack_sample.py).
"""
import gzip
import importlib
from pathlib import Path

import pandas as pd
import pytest
from deltalake import DeltaTable

FIXTURE = Path(__file__).parent / "fixtures" / "pack_sample"
DAY = "2026-08-31"


@pytest.fixture
def ing(tmp_path, monkeypatch):
    monkeypatch.setenv("LAKE_ROOT", str(tmp_path / "lake"))
    monkeypatch.setenv("PACK_DIR", str(FIXTURE))
    monkeypatch.setenv("PSEUDO_SALT", "test-salt")
    import neoretail.config
    import neoretail.ingest
    import neoretail.lake
    import neoretail.pseudo
    for m in (neoretail.config, neoretail.lake, neoretail.pseudo, neoretail.ingest):
        importlib.reload(m)
    return neoretail.ingest


def bronze(tmp_path, table) -> pd.DataFrame:
    return DeltaTable(str(tmp_path / "lake" / "bronze" / table)).to_pandas()


def raw(rel) -> pd.DataFrame:
    return pd.read_csv(FIXTURE / rel, dtype=str, keep_default_na=False, na_values=[""])


def test_daily_rerun_same_day_is_idempotent(ing, tmp_path):
    n1 = ing.ingest("pos_sales", DAY)
    n2 = ing.ingest("pos_sales", "2026-08-30")
    ing.ingest("pos_sales", DAY)  # rejeu (retry Airflow / backfill)

    df = bronze(tmp_path, "pos_sales")
    assert n1 > 0 and n2 > 0
    assert (df["_partition_date"] == DAY).sum() == n1
    assert len(df) == n1 + n2 and df["sale_id"].is_unique


def test_daily_only_loads_rows_of_the_day(ing, tmp_path):
    ing.ingest("orders", DAY)
    df = bronze(tmp_path, "orders")
    expected = raw("raw/orders/orders.csv.gz")["order_ts"].str.startswith(DAY).sum()
    assert len(df) == expected and df["order_ts"].str.startswith(DAY).all()


def test_history_is_idempotent_and_partitioned_by_business_date(ing, tmp_path):
    n = ing.ingest_history("returns")
    assert ing.ingest_history("returns") == n  # rejeu complet : même résultat
    df = bronze(tmp_path, "returns")
    assert len(df) == n == len(raw("raw/returns/returns.csv.gz"))
    assert (df["_partition_date"] == df["return_ts"].str[:10]).all()


def test_daily_after_history_does_not_duplicate(ing, tmp_path):
    n = ing.ingest_history("orders")
    ing.ingest("orders", DAY)
    df = bronze(tmp_path, "orders")
    assert len(df) == n and df["order_id"].is_unique


def test_order_items_take_the_date_of_their_order(ing, tmp_path):
    ing.ingest_history("order_items")
    items = bronze(tmp_path, "order_items")
    orders = raw("raw/orders/orders.csv.gz")
    merged = items.merge(orders[["order_id", "order_ts"]], on="order_id")
    assert len(merged) == len(items)
    assert (merged["_partition_date"] == merged["order_ts"].str[:10]).all()

    ing.ingest("order_items", DAY)
    day_orders = set(orders.loc[orders["order_ts"].str.startswith(DAY), "order_id"])
    df = bronze(tmp_path, "order_items")
    assert set(df.loc[df["_partition_date"] == DAY, "order_id"]) <= day_orders


def test_day_without_data_empties_partition_without_error(ing, tmp_path):
    ing.ingest("pos_sales", DAY)
    assert ing.ingest("pos_sales", "2020-01-01") == 0
    assert (bronze(tmp_path, "pos_sales")["_partition_date"] == DAY).all()


def test_referentials_are_snapshotted(ing, tmp_path):
    n = ing.ingest_history("stores")
    ing.ingest("stores", DAY)
    df = bronze(tmp_path, "stores")
    assert set(df["_partition_date"]) == {"2026-08-31"} and len(df) == n  # PACK_END_DATE = DAY


def test_customer_pii_is_minimized_and_hashed_consistently(ing, tmp_path):
    from neoretail.pseudo import pseudonymize_value

    ing.ingest_history("customers")
    ing.ingest_history("pos_sales")
    cust, pos = bronze(tmp_path, "customers"), bronze(tmp_path, "pos_sales")

    for forbidden in ("customer_id", "customer_key", "email_pseudo", "phone_pseudo"):
        assert forbidden not in cust.columns
    assert "customer_id" not in pos.columns

    raw_cust = raw("raw/customers/customers.csv.gz")
    assert set(cust["customer_id_hash"]) == {pseudonymize_value(c) for c in raw_cust["customer_id"]}

    # même hash que le consumer streaming -> jointures batch / clickstream possibles
    raw_pos = raw("raw/pos/pos_sales.csv.gz")
    assert pos["customer_id_hash"].isna().sum() == raw_pos["customer_id"].isna().sum() > 0
    assert set(pos["customer_id_hash"].dropna()) <= set(cust["customer_id_hash"])


def test_cdc_jsonl_is_loaded_as_text_like_csv(ing, tmp_path):
    ing.ingest_history("customer_updates")
    df = bronze(tmp_path, "customer_updates")
    with gzip.open(FIXTURE / "cdc" / "customer_updates.jsonl.gz", "rt") as f:
        n = sum(1 for _ in f)
    assert len(df) == n
    assert set(df["op"]) <= {"U", "D"} and "customer_id" not in df.columns
    assert set(df["new_consent_marketing"].dropna()) <= {"true", "false"}
    assert df["customer_id_hash"].notna().all()
    assert "D" in set(df["op"])  # suppressions CDC présentes dans l'échantillon
