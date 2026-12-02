"""Règles qualité pilotées par les contrats : séparation bloquant / warn, fraîcheur, complétude, contrats valides."""
import glob
from pathlib import Path

import duckdb
import pandas as pd
import yaml

import run_checks

CONTRACTS = sorted(glob.glob(str(Path(__file__).parents[1] / "quality" / "contracts" / "*.yml")))
CONTRACT = {
    "dataset": "gold.t",
    "columns": [
        {"name": "id", "required": True, "unique": True},
        {"name": "flag", "allowed": [False], "mostly": 0.95, "severity": "warn"},
    ],
}


def test_error_and_warn_rules_are_split_and_mostly_applies_to_warn():
    errors = run_checks.expectations_from_contract(CONTRACT, "error")
    warns = run_checks.expectations_from_contract(CONTRACT, "warn")
    assert {type(e).__name__ for e in errors} == {"ExpectColumnToExist", "ExpectColumnValuesToNotBeNull",
                                                  "ExpectColumnValuesToBeUnique"}
    assert [type(e).__name__ for e in warns] == ["ExpectColumnValuesToBeInSet"]
    assert warns[0].mostly == 0.95


def test_freshness_passes_when_ds_is_covered_and_fails_when_late():
    contract = {"sla": {"freshness_column": "d", "freshness_days": 0}}
    df = pd.DataFrame({"d": pd.to_datetime(["2026-08-30", "2026-08-31"])})
    assert run_checks.check_freshness(contract, df, "2026-08-31")["success"]
    late = run_checks.check_freshness(contract, df, "2026-09-02")
    assert not late["success"] and late["latest"] == "2026-08-31"
    assert run_checks.check_freshness({}, df, "2026-08-31") is None


def test_completeness_ratio_from_quarantine(tmp_path):
    con = duckdb.connect()
    con.execute("create schema silver")
    con.execute("create table silver.stg_returns as select range as id from range(100)")
    con.execute("create table silver.dq_quarantine as select 'returns' as source_table from range(4)")
    cfg = tmp_path / "c.yml"
    cfg.write_text(yaml.safe_dump({"sources": {"returns": {"total": "silver.stg_returns", "min_ratio": 0.95,
                                                           "severity": "warn"}}}))
    (res,) = run_checks.check_completeness(con, str(cfg))
    assert res["ratio"] == 0.96 and res["success"] and res["quarantined"] == 4


def test_completeness_is_measured_on_the_processed_day(tmp_path):
    """Une livraison du jour corrompue à 50 % doit échouer même si l'historique reste à > 99 %."""
    con = duckdb.connect()
    con.execute("create schema silver")
    con.execute("create table silver.stg_pos_sales as select range as id, "
                "case when range < 990 then date '2026-08-30' else date '2026-08-31' end as _partition_date "
                "from range(1000)")
    con.execute("create table silver.dq_quarantine as select 'pos_sales' as source_table, "
                "date '2026-08-31' as record_date from range(5)")
    cfg = tmp_path / "c.yml"
    cfg.write_text(yaml.safe_dump({"sources": {"pos_sales": {"total": "silver.stg_pos_sales", "min_ratio": 0.99}}}))
    (day,) = run_checks.check_completeness(con, str(cfg), "2026-08-31")
    assert day["total"] == 10 and day["ratio"] == 0.5 and not day["success"]
    assert day["ratio_history"] == 0.995
    (other,) = run_checks.check_completeness(con, str(cfg), "2026-08-30")
    assert other["ratio"] == 1 and other["success"]


def test_all_contracts_are_valid():
    assert len(CONTRACTS) >= 12
    for path in CONTRACTS:
        c = yaml.safe_load(open(path, encoding="utf-8"))
        assert c["dataset"].startswith("gold.") and c["owner"] and c["columns"], path
        for col in c["columns"]:
            assert col.get("severity", "error") in run_checks.SEVERITIES, (path, col)
            assert 0 < col.get("mostly", 1) <= 1, (path, col)
        assert run_checks.expectations_from_contract(c, "error"), path
