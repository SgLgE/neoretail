"""Contrôles qualité Great Expectations pilotés par les data contracts (quality/contracts/*.yml).

Pour chaque contrat :
  1. génère DEUX suites GE :
       - contract__<table>        règles BLOQUANTES (severity: error, défaut) ;
       - contract__<table>__warn  règles WARN (severity: warn) : défauts connus de la source, suivis avec un seuil
                                  `mostly` (part minimale de lignes conformes), non bloquants (cf. ADR 0005) ;
  2. valide la table correspondante dans le warehouse DuckDB ;
  3. contrôle la FRAÎCHEUR (sla.freshness_column >= ds - sla.freshness_days) et les colonnes PII interdites.
Puis, globalement :
  4. COMPLÉTUDE (SLO 3, quality/completeness.yml) : part des lignes sources qui ne sont pas en quarantaine ;
  5. publie les Data Docs (quality/gx/uncommitted/data_docs/local_site/index.html) ;
  6. écrit un résumé JSON (quality/reports/quality_<ds>.json) : consommé par l'observabilité.

Code retour ≠ 0 si une règle BLOQUANTE est violée -> la tâche Airflow échoue et déclenche l'alerte.
Les règles warn sont visibles (console, rapport, data docs) mais n'arrêtent pas le pipeline.

Usage : python run_checks.py [--ds 2026-09-01] [--warehouse path.duckdb]
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import sys
from datetime import UTC, date, datetime, timedelta

import duckdb
import great_expectations as gx
import great_expectations.expectations as gxe
import yaml

HERE = os.path.dirname(os.path.abspath(__file__))
SEVERITIES = ("error", "warn")


def expectations_from_contract(contract: dict, severity: str = "error") -> list:
    """Expectations GE des colonnes du contrat ayant la sévérité demandée.

    Une colonne peut apparaître plusieurs fois dans le contrat (ex. not null bloquant + domaine en warn).
    `mostly` (0..1) s'applique aux règles ligne à ligne : part minimale de lignes conformes.
    """
    exps: list = []
    for col in contract["columns"]:
        if col.get("severity", "error") != severity:
            continue
        name = col["name"]
        kw = {"mostly": col["mostly"]} if "mostly" in col else {}
        if severity == "error":
            exps.append(gxe.ExpectColumnToExist(column=name))
        if col.get("required"):
            exps.append(gxe.ExpectColumnValuesToNotBeNull(column=name, **kw))
        if col.get("unique"):
            exps.append(gxe.ExpectColumnValuesToBeUnique(column=name, **kw))
        if "allowed" in col:
            exps.append(gxe.ExpectColumnValuesToBeInSet(column=name, value_set=col["allowed"], **kw))
        if "min" in col or "max" in col:
            exps.append(gxe.ExpectColumnValuesToBeBetween(column=name, min_value=col.get("min"),
                                                          max_value=col.get("max"), **kw))
        if "regex" in col:
            exps.append(gxe.ExpectColumnValuesToMatchRegex(column=name, regex=col["regex"], **kw))
    return exps


def check_forbidden_columns(contract: dict, df_columns: list[str]) -> list[str]:
    """Contrôle RGPD : aucune colonne PII en clair ne doit apparaître dans le dataset."""
    return [c for c in contract.get("forbidden_columns", []) if c in df_columns]


def check_freshness(contract: dict, df, ds: str) -> dict | None:
    """SLO fraîcheur : la date la plus récente du dataset doit couvrir le jour traité (ds - tolérance)."""
    sla = contract.get("sla") or {}
    col = sla.get("freshness_column")
    if not col:
        return None
    lag = int(sla.get("freshness_days", 0))
    expected = date.fromisoformat(ds) - timedelta(days=lag)
    latest = df[col].max() if len(df) else None
    latest = latest.date() if hasattr(latest, "date") and callable(latest.date) else latest
    ok = latest is not None and latest >= expected
    return {"column": col, "latest": str(latest), "expected_at_least": str(expected), "success": bool(ok)}


def check_completeness(con, path: str, ds: str | None = None) -> list[dict]:
    """SLO complétude : 1 - lignes en quarantaine / lignes sources, par source (quality/completeness.yml).

    Le ratio qui décide (`ratio`) porte sur le JOUR TRAITÉ (`_partition_date = ds`, quarantaine sur
    `record_date = ds`) : une livraison quotidienne corrompue est détectée même si elle pèse peu sur
    l'historique. `ratio_history` (tout l'historique) est donné à titre d'information. Jour sans ligne : 1.
    """
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as f:
        cfg = yaml.safe_load(f)
    q_hist = dict(con.execute("select source_table, count(*) from silver.dq_quarantine group by 1").fetchall())
    q_day = dict(con.execute("select source_table, count(*) from silver.dq_quarantine "
                             "where cast(record_date as date) = cast(? as date) group by 1", [ds]).fetchall()
                 ) if ds else {}
    out = []
    for source, rule in cfg["sources"].items():
        total_hist = con.execute(f"select count(*) from {rule['total']}").fetchone()[0]
        ratio_hist = 1 - q_hist.get(source, 0) / total_hist if total_hist else 1.0
        if ds:
            total = con.execute(f"select count(*) from {rule['total']} "
                                "where cast(_partition_date as date) = cast(? as date)", [ds]).fetchone()[0]
            quarantined = q_day.get(source, 0)
        else:
            total, quarantined = total_hist, q_hist.get(source, 0)
        ratio = 1 - quarantined / total if total else 1.0
        out.append({"source": source, "scope": f"jour {ds}" if ds else "historique", "total": total,
                    "quarantined": quarantined, "ratio": round(ratio, 5), "ratio_history": round(ratio_hist, 5),
                    "min_ratio": rule["min_ratio"], "severity": rule.get("severity", "error"),
                    "success": ratio >= rule["min_ratio"]})
    return out


def _failed(result) -> list[str]:
    return [r.expectation_config.type + ":" + str(r.expectation_config.kwargs.get("column"))
            for r in result.results if not r.success]


def run_suite(context, datasource, asset_name: str, suite_name: str, exps: list, df):
    """Crée / met à jour la suite et sa validation, l'exécute sur le DataFrame (stockée pour les data docs)."""
    try:
        asset = datasource.get_asset(asset_name)
    except LookupError:
        asset = datasource.add_dataframe_asset(name=asset_name)
    try:
        batch_def = asset.get_batch_definition("full")
    except (KeyError, LookupError):
        batch_def = asset.add_batch_definition_whole_dataframe("full")
    suite = context.suites.add_or_update(gx.ExpectationSuite(name=suite_name))
    for exp in exps:
        suite.add_expectation(exp)
    vd = context.validation_definitions.add_or_update(
        gx.ValidationDefinition(name=f"validate__{suite_name}", data=batch_def, suite=suite))
    return vd.run(batch_parameters={"dataframe": df})


def push_metrics(summary: dict) -> None:
    """SLI qualité / complétude / fraîcheur -> Pushgateway (dashboard SLO + alertes Grafana). Jamais bloquant."""
    try:
        from neoretail.metrics import push
    except ImportError:  # lib non installée (exécution isolée) : pas d'observabilité
        return
    ds_ts = datetime.combine(date.fromisoformat(summary["ds"]), datetime.min.time(), UTC).timestamp()
    stale = [d["dataset"] for d in summary["datasets"] if d["freshness"] and not d["freshness"]["success"]]
    push("neoretail_quality", {
        "neoretail_quality_success": float(summary["success"]),
        "neoretail_quality_blocking_failed_datasets": sum(not d["success"] for d in summary["datasets"]),
        "neoretail_quality_warnings": summary["n_warnings"],
        "neoretail_quality_gold_coverage": summary["gold_coverage"],
        "neoretail_quality_stale_datasets": len(stale),
        "neoretail_quality_last_run_timestamp": datetime.now(UTC).timestamp(),
        "neoretail_quality_ds_timestamp": ds_ts,
        "neoretail_completeness_ratio": [({"source": c["source"], "severity": c["severity"]}, c["ratio"])
                                         for c in summary["completeness"]],
        "neoretail_completeness_ratio_history": [({"source": c["source"]}, c["ratio_history"])
                                                 for c in summary["completeness"]],
        "neoretail_quality_dataset_success": [({"dataset": d["dataset"]}, float(d["success"]))
                                              for d in summary["datasets"]],
    }, help_text={
        "neoretail_quality_success": "1 si toutes les règles bloquantes du jour traité passent (SLO 4)",
        "neoretail_completeness_ratio": "1 - quarantaine / lignes sources du jour traité (SLO 3)",
        "neoretail_quality_stale_datasets": "tables Gold dont la fraîcheur est KO (SLO 1)",
    })


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--ds", default=datetime.now(UTC).date().isoformat())
    ap.add_argument("--warehouse", default=os.getenv("DUCKDB_PATH", "/opt/lake/warehouse_dev.duckdb"))
    ap.add_argument("--contracts", default=os.path.join(HERE, "contracts"))
    ap.add_argument("--completeness", default=os.path.join(HERE, "completeness.yml"))
    args = ap.parse_args()

    context = gx.get_context(mode="file", project_root_dir=HERE)
    datasource = context.data_sources.add_or_update_pandas(name="warehouse")
    con = duckdb.connect(args.warehouse, read_only=True)

    summary = {"ds": args.ds, "run_at": datetime.now(UTC).isoformat(), "datasets": []}
    all_ok = True

    for path in sorted(glob.glob(os.path.join(args.contracts, "*.yml"))):
        with open(path, encoding="utf-8") as f:
            contract = yaml.safe_load(f)
        dataset = contract["dataset"]
        schema, table = dataset.split(".")
        exists = con.execute("select count(*) from information_schema.tables where table_schema = ? "
                             "and table_name = ?", [schema, table]).fetchone()[0]
        if not exists and contract.get("optional"):  # ex. forecast_demand avant le 1er run ML
            print(f"[-- ] {dataset:<26} table absente (contrat optionnel) : ignorée")
            continue
        df = con.execute(f"select * from {dataset}").df()
        asset_name = dataset.replace(".", "__")

        res = run_suite(context, datasource, asset_name, f"contract__{asset_name}",
                        expectations_from_contract(contract, "error"), df)
        warn_exps = expectations_from_contract(contract, "warn")
        warn_res = (run_suite(context, datasource, asset_name, f"contract__{asset_name}__warn", warn_exps, df)
                    if warn_exps else None)

        forbidden = check_forbidden_columns(contract, list(df.columns))
        freshness = check_freshness(contract, df, args.ds)
        ok = bool(res.success) and not forbidden and (freshness is None or freshness["success"])
        all_ok &= ok
        stats = res.statistics
        warnings = _failed(warn_res) if warn_res else []
        summary["datasets"].append({
            "dataset": dataset, "rows": len(df), "success": ok,
            "evaluated": stats["evaluated_expectations"], "passed": stats["successful_expectations"],
            "success_percent": stats["success_percent"], "failed": _failed(res), "forbidden_columns": forbidden,
            "freshness": freshness,
            "warn_evaluated": warn_res.statistics["evaluated_expectations"] if warn_res else 0,
            "warnings": warnings,
        })
        status = "OK " if ok else "KO "
        extra = ""
        if _failed(res):
            extra += f" {_failed(res)}"
        if forbidden:
            extra += f" PII: {forbidden}"
        if freshness and not freshness["success"]:
            extra += f" FRAÎCHEUR: {freshness['latest']} < {freshness['expected_at_least']}"
        if warnings:
            extra += f" | warn: {warnings}"
        print(f"[{status}] {dataset:<26} {stats['successful_expectations']}/{stats['evaluated_expectations']}"
              f" bloquantes, {len(warn_exps) - len(warnings)}/{len(warn_exps)} warn{extra}")

    # Complétude (SLO 3) : part des lignes sources arrivées en Gold
    summary["completeness"] = check_completeness(con, args.completeness, args.ds)
    for c in summary["completeness"]:
        tag = "OK " if c["success"] else ("KO " if c["severity"] == "error" else "WARN")
        all_ok &= c["success"] or c["severity"] != "error"
        print(f"[{tag}] complétude {c['source']:<12} {c['ratio']:.2%} (min {c['min_ratio']:.0%}, "
              f"{c['quarantined']} en quarantaine / {c['total']} le {args.ds} ; historique {c['ratio_history']:.2%})")

    # Couverture qualité des tables Gold (objectif barème : > 80 %)
    gold_tables = {r[0] for r in con.execute(
        "select table_name from information_schema.tables where table_schema = 'gold'").fetchall()}
    covered = {d["dataset"].split(".")[1] for d in summary["datasets"]}
    summary["gold_coverage"] = round(len(covered & gold_tables) / max(len(gold_tables), 1), 3)
    summary["n_warnings"] = sum(len(d["warnings"]) for d in summary["datasets"]) + sum(
        1 for c in summary["completeness"] if not c["success"] and c["severity"] == "warn")
    summary["success"] = all_ok
    n_cov = len(covered & gold_tables)
    print(f"Couverture contrats sur Gold : {summary['gold_coverage']:.0%} ({n_cov}/{len(gold_tables)})"
          f" ; {summary['n_warnings']} alerte(s) warn")

    context.build_data_docs()
    push_metrics(summary)
    os.makedirs(os.path.join(HERE, "reports"), exist_ok=True)
    with open(os.path.join(HERE, "reports", f"quality_{args.ds}.json"), "w") as f:
        json.dump(summary, f, indent=2, default=str)
    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main())
