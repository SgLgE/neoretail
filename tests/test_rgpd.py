"""RGPD, droit à l'effacement : purge de Bronze à partir des suppressions du CDC (src/neoretail/rgpd.py)."""
import gzip
import importlib
import json
import sys
from pathlib import Path

import pytest
from deltalake import DeltaTable

FIXTURE = Path(__file__).parent / "fixtures" / "pack_sample"
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "streaming"))


@pytest.fixture
def lake(tmp_path, monkeypatch):
    """Bronze complet sur l'échantillon du pack ; quelques transactions rattachées à un client effacé."""
    monkeypatch.setenv("LAKE_ROOT", str(tmp_path / "lake"))
    monkeypatch.setenv("PACK_DIR", str(FIXTURE))
    monkeypatch.setenv("PSEUDO_SALT", "test-salt")
    monkeypatch.delenv("PUSHGATEWAY_URL", raising=False)
    import neoretail.config
    import neoretail.ingest
    import neoretail.lake
    import neoretail.pseudo
    import neoretail.rgpd
    for m in (neoretail.config, neoretail.lake, neoretail.pseudo, neoretail.ingest, neoretail.rgpd):
        importlib.reload(m)
    import consumer  # pas de reload : ses métriques Prometheus sont globales au process
    monkeypatch.setattr(consumer, "pseudonymize_value", neoretail.pseudo.pseudonymize_value)
    for name in neoretail.ingest.SOURCES:
        neoretail.ingest.ingest_history(name)
    events = [json.loads(line) for line in gzip.open(FIXTURE / "stream" / "clickstream.jsonl.gz", "rt")]
    neoretail.lake.append(consumer.to_bronze_df(events), "bronze", "clickstream", ["event_date"])

    rgpd = neoretail.rgpd
    victim = rgpd.erased_customers()[0]
    for table in ("orders", "pos_sales", "clickstream"):  # 3 transactions du client effacé dans chaque table
        dt = DeltaTable(str(tmp_path / "lake" / "bronze" / table))
        ids = dt.to_pandas(columns=["customer_id_hash"])["customer_id_hash"].dropna().unique()[:3].tolist()
        dt.update({"customer_id_hash": f"'{victim}'"}, predicate=f"customer_id_hash IN {rgpd._in_list(ids)}")
    return rgpd, tmp_path / "lake" / "bronze"


def df(bronze: Path, table: str):
    return DeltaTable(str(bronze / table)).to_pandas()


def test_effacement_supprime_le_client_et_anonymise_ses_transactions(lake):
    rgpd, bronze = lake
    erased = set(rgpd.erased_customers())
    assert len(erased) == 5
    before = {t: len(df(bronze, t)) for t in ("orders", "pos_sales", "clickstream")}

    report = rgpd.purge_bronze(vacuum=True)

    assert report["erased_customers"] == 5
    assert not erased & set(df(bronze, "customers")["customer_id_hash"])           # référentiel : supprimé
    for table, n in before.items():                                                # transactions : gardées
        rows = df(bronze, table)
        assert len(rows) == n, f"{table} : aucune transaction ne doit être supprimée"
        assert not erased & set(rows["customer_id_hash"].dropna()), f"{table} : client effacé encore présent"
        assert report["tables"][table]["rows"] >= 3
    cdc = df(bronze, "customer_updates")
    kept = cdc[cdc["customer_id_hash"].isin(erased)]
    assert set(kept["op"]) == {"D"}                                                # trace de suppression seule
    assert kept[list(rgpd.CDC_ATTRS)].isna().all().all()                           # ... sans attributs


def test_effacement_idempotent_et_vacuum_physique(lake):
    rgpd, bronze = lake
    first = rgpd.purge_bronze(vacuum=True)
    assert first["tables"]["customers"]["files"] > 0                               # anciennes versions supprimées
    second = rgpd.purge_bronze(vacuum=True)
    assert all(r["rows"] == 0 for r in second["tables"].values())                  # rien à refaire
    # time travel impossible vers la version d'avant la purge : fichiers physiquement supprimés
    dt = DeltaTable(str(bronze / "customers"))
    dt.load_as_version(0)
    with pytest.raises(OSError):
        dt.to_pandas()
