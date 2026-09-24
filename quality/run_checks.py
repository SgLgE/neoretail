"""Contrôles qualité Great Expectations pilotés par les data contracts (quality/contracts/*.yml).

Pour chaque contrat :
  1. génère une suite GE (colonnes présentes, not null, unicité, domaines, bornes, regex, colonnes interdites)
  2. valide la table correspondante dans le warehouse DuckDB
  3. publie les Data Docs (quality/gx/uncommitted/data_docs/local_site/index.html)
  4. écrit un résumé JSON (quality/reports/) : consommé par l'observabilité (taux de réussite, couverture Gold)

Code retour ≠ 0 si un contrat est violé -> la tâche Airflow échoue et déclenche l'alerte.

Usage : python run_checks.py [--ds 2026-09-01] [--warehouse path.duckdb]
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import sys
from datetime import datetime, timezone

import duckdb
import great_expectations as gx
import great_expectations.expectations as gxe
import yaml

HERE = os.path.dirname(os.path.abspath(__file__))


def expectations_from_contract(contract: dict) -> list:
    exps: list = []
    for col in contract["columns"]:
        name = col["name"]
        exps.append(gxe.ExpectColumnToExist(column=name))
        if col.get("required"):
            exps.append(gxe.ExpectColumnValuesToNotBeNull(column=name))
        if col.get("unique"):
            exps.append(gxe.ExpectColumnValuesToBeUnique(column=name))
        if "allowed" in col:
            exps.append(gxe.ExpectColumnValuesToBeInSet(column=name, value_set=col["allowed"]))
        if "min" in col or "max" in col:
            exps.append(gxe.ExpectColumnValuesToBeBetween(column=name, min_value=col.get("min"),
                                                          max_value=col.get("max")))
        if "regex" in col:
            exps.append(gxe.ExpectColumnValuesToMatchRegex(column=name, regex=col["regex"]))
    return exps


def check_forbidden_columns(contract: dict, df_columns: list[str]) -> list[str]:
    """Contrôle RGPD : aucune colonne PII en clair ne doit apparaître dans le dataset."""
    return [c for c in contract.get("forbidden_columns", []) if c in df_columns]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--ds", default=datetime.now(timezone.utc).date().isoformat())
    ap.add_argument("--warehouse", default=os.getenv("DUCKDB_PATH", "/opt/lake/warehouse_dev.duckdb"))
    ap.add_argument("--contracts", default=os.path.join(HERE, "contracts"))
    args = ap.parse_args()

    context = gx.get_context(mode="file", project_root_dir=HERE)
    datasource = context.data_sources.add_or_update_pandas(name="warehouse")
    con = duckdb.connect(args.warehouse, read_only=True)

    summary = {"ds": args.ds, "run_at": datetime.now(timezone.utc).isoformat(), "datasets": []}
    all_ok = True

    for path in sorted(glob.glob(os.path.join(args.contracts, "*.yml"))):
        with open(path, encoding="utf-8") as f:
            contract = yaml.safe_load(f)
        dataset = contract["dataset"]
        df = con.sql(f"select * from {dataset}").df()

        asset_name = dataset.replace(".", "__")
        try:
            asset = datasource.get_asset(asset_name)
        except LookupError:
            asset = datasource.add_dataframe_asset(name=asset_name)
        try:
            batch_def = asset.get_batch_definition("full")
        except (KeyError, LookupError):
            batch_def = asset.add_batch_definition_whole_dataframe("full")

        suite = context.suites.add_or_update(gx.ExpectationSuite(name=f"contract__{asset_name}"))
        for exp in expectations_from_contract(contract):
            suite.add_expectation(exp)

        vd = context.validation_definitions.add_or_update(
            gx.ValidationDefinition(name=f"validate__{asset_name}", data=batch_def, suite=suite)
        )
        result = vd.run(batch_parameters={"dataframe": df})

        forbidden = check_forbidden_columns(contract, list(df.columns))
        stats = result.statistics
        ok = bool(result.success) and not forbidden
        all_ok &= ok
        failed = [r.expectation_config.type + ":" + str(r.expectation_config.kwargs.get("column"))
                  for r in result.results if not r.success]
        summary["datasets"].append({
            "dataset": dataset, "rows": len(df), "success": ok,
            "evaluated": stats["evaluated_expectations"], "passed": stats["successful_expectations"],
            "success_percent": stats["success_percent"], "failed": failed, "forbidden_columns": forbidden,
        })
        status = "OK " if ok else "KO "
        print(f"[{status}] {dataset:<24} {stats['successful_expectations']}/{stats['evaluated_expectations']}"
              f" expectations {failed if failed else ''}{' PII: ' + str(forbidden) if forbidden else ''}")

    # Couverture qualité des tables Gold (objectif barème : > 80 %)
    gold_tables = {r[0] for r in con.sql(
        "select table_name from information_schema.tables where table_schema = 'gold'").fetchall()}
    covered = {d["dataset"].split(".")[1] for d in summary["datasets"]}
    summary["gold_coverage"] = round(len(covered & gold_tables) / max(len(gold_tables), 1), 3)
    print(f"Couverture contrats sur Gold : {summary['gold_coverage']:.0%} ({len(covered & gold_tables)}/{len(gold_tables)})")
    print("  (les tests dbt couvrent aussi Gold : voir `dbt test`)")

    context.build_data_docs()
    os.makedirs(os.path.join(HERE, "reports"), exist_ok=True)
    with open(os.path.join(HERE, "reports", f"quality_{args.ds}.json"), "w") as f:
        json.dump(summary, f, indent=2, default=str)
    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main())
