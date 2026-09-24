"""Rejouer l'ingestion d'un même jour ne doit pas créer de doublons (idempotence)."""
import importlib
import subprocess
import sys

from deltalake import DeltaTable


def test_rerun_same_day_is_idempotent(tmp_path, monkeypatch):
    raw, lake = tmp_path / "raw", tmp_path / "lake"
    subprocess.run([sys.executable, "scripts/generate_data.py", "--days", "2", "--out", str(raw),
                    "--products", "50", "--customers", "100", "--tickets-per-day", "50"], check=True)
    monkeypatch.setenv("LAKE_ROOT", str(lake))
    monkeypatch.setenv("RAW_DATA_DIR", str(raw))
    import neoretail.config
    import neoretail.ingest
    import neoretail.lake
    for m in (neoretail.config, neoretail.lake, neoretail.ingest):
        importlib.reload(m)

    n1 = neoretail.ingest.ingest("pos_sales", "2026-08-01")
    neoretail.ingest.ingest("pos_sales", "2026-08-02")
    neoretail.ingest.ingest("pos_sales", "2026-08-01")  # rejeu

    df = DeltaTable(str(lake / "bronze" / "pos_sales")).to_pandas()
    assert (df["_ingest_date"] == "2026-08-01").sum() == n1
