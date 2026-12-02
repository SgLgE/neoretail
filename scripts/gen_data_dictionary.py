"""Génère docs/data_dictionary.md à partir des sources de vérité du projet (ne pas éditer le .md à la main).

  - ingestion (src/neoretail/ingest.py, SOURCES) : fichiers du pack, partitionnement, PII pseudonymisées / supprimées ;
  - dbt (target/manifest.json, après `dbt parse` ou `dbt build`) : descriptions des modèles et colonnes, tests ;
  - contrats (quality/contracts/*.yml) : propriétaire, consommateurs, PII, fraîcheur, règles bloquantes et warn ;
  - warehouse DuckDB (DUCKDB_PATH, optionnel) : types réels des colonnes.

Usage : python scripts/gen_data_dictionary.py [--check]   (--check : échoue si le fichier n'est pas à jour, CI)
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import sys

import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))
from neoretail.ingest import SOURCES  # noqa: E402

OUT = os.path.join(ROOT, "docs", "data_dictionary.md")


def load_manifest() -> dict:
    path = os.path.join(ROOT, "dbt", "target", "manifest.json")
    if not os.path.exists(path):
        sys.exit("dbt/target/manifest.json absent : lancer `dbt parse` (ou make lint) avant.")
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def load_contracts() -> dict[str, dict]:
    out = {}
    for path in sorted(glob.glob(os.path.join(ROOT, "quality", "contracts", "*.yml"))):
        with open(path, encoding="utf-8") as f:
            c = yaml.safe_load(f)
        out[c["dataset"].split(".")[1]] = c
    return out


def load_types(warehouse: str | None) -> dict[tuple[str, str], str]:
    if not warehouse or not os.path.exists(warehouse):
        return {}
    import duckdb
    with duckdb.connect(warehouse, read_only=True) as con:
        rows = con.execute("select table_name, column_name, data_type from information_schema.columns "
                           "where table_schema in ('silver', 'gold')").fetchall()
    return {(t, c): typ for t, c, typ in rows}


def tests_by_column(manifest: dict) -> dict[tuple[str, str], list[str]]:
    out: dict[tuple[str, str], list[str]] = {}
    for node in manifest["nodes"].values():
        if node["resource_type"] != "test" or not node.get("attached_node"):
            continue
        model = node["attached_node"].split(".")[-1]
        col = node.get("column_name") or "(table)"
        name = node["test_metadata"]["name"] if node.get("test_metadata") else node["name"]
        out.setdefault((model, col), []).append(name.replace("relationships", "FK"))
    return out


def contract_rules(contract: dict | None, column: str) -> str:
    if not contract:
        return ""
    parts = []
    for col in contract["columns"]:
        if col["name"] != column:
            continue
        sev = col.get("severity", "error")
        rule = []
        if col.get("required"):
            rule.append("non nul")
        if col.get("unique"):
            rule.append("unique")
        if "allowed" in col:
            rule.append("∈ {" + ", ".join(str(v) for v in col["allowed"]) + "}")
        if "min" in col or "max" in col:
            rule.append(f"[{col.get('min', '')} ; {col.get('max', '')}]")
        if "regex" in col:
            rule.append(f"regex `{col['regex']}`")
        if "mostly" in col:
            rule.append(f"≥ {col['mostly']:.1%} des lignes")
        if rule:
            parts.append(("**warn** " if sev == "warn" else "") + ", ".join(rule))
    return " ; ".join(parts)


def esc(text: str | None) -> str:
    return (text or "").replace("|", "\\|").replace("\n", " ").strip()


def render(manifest: dict, contracts: dict, types: dict) -> str:
    tests = tests_by_column(manifest)
    models = {n["name"]: n for n in manifest["nodes"].values() if n["resource_type"] == "model"}
    lines = [
        "# Dictionnaire de données — NeoRetail",
        "",
        "> **Fichier généré** par `scripts/gen_data_dictionary.py` (ne pas éditer à la main).",
        "> Sources : descriptions dbt (`dbt/models/**/_*.yml`), contrats (`quality/contracts/`),",
        "> ingestion (`src/neoretail/ingest.py`).",
        "> Catalogue interactif et lineage : dbt docs, servi avec les data docs Great Expectations (`make docs`).",
        "",
        "Conventions : montants en euros (EUR), nets de remise.",
        "Clés de substitution `*_key` = md5 de la clé naturelle.",
        "Dates clés `date_key` = AAAAMMJJ. Colonnes techniques `_partition_date`, `_ingested_at`, `_source`,",
        "`_kafka_*` : traçabilité (lineage) Bronze.",
        "",
        "## 1. Sources (pack) → Bronze",
        "",
        "Bronze = données brutes en texte, Delta Lake sur MinIO, une table par source. RGPD : minimisation et",
        "pseudonymisation **dès l'ingestion** (HMAC-SHA256 salé, même fonction en batch et en streaming).",
        "",
        "| Table Bronze | Fichier du pack | Partition `_partition_date` | Pseudonymisé (→ `_hash`) | Supprimé |",
        "|---|---|---|---|---|",
    ]
    for name, spec in SOURCES.items():
        if spec.date_col:
            part = f"date de `{spec.date_col}`"
        elif spec.date_from:
            part = f"date de `{spec.date_from[2]}` de `{spec.date_from[0]}`"
        else:
            part = "snapshot du jour (référentiel)"
        lines.append(f"| `{name}` | `{spec.path}` | {part} | {', '.join(spec.hash_cols) or '—'} "
                     f"| {', '.join(spec.drop_cols) or '—'} |")
    lines += ["| `clickstream` | `stream/clickstream.jsonl.gz` via Kafka (rejeu) | `event_date` "
              "| customer_id | — |", ""]

    lines += ["## 2. Silver (dbt : `stg_*` typage / dédoublonnage, `int_*` règles qualité)", "",
              "| Modèle | Description |", "|---|---|"]
    for name in sorted(models):
        node = models[name]
        if node["config"].get("schema") == "silver" or node["path"].startswith(("staging", "intermediate")):
            lines.append(f"| `{name}` | {esc(node['description'])} |")
    lines.append("")

    lines += ["## 3. Gold (schéma en étoile + semantic layer)", ""]
    gold = [n for n in sorted(models) if models[n]["path"].startswith("marts")]
    lines += ["| Table | Grain / description | Propriétaire | Consommateurs | PII |", "|---|---|---|---|---|"]
    for name in gold:
        c = contracts.get(name, {})
        lines.append(f"| [`{name}`](#{name}) | {esc(models[name]['description'])} | {c.get('owner', '—')} "
                     f"| {', '.join(c.get('consumers', [])) or '—'} | {c.get('pii', False)} |")
    lines.append("")
    for name in gold:
        node, c = models[name], contracts.get(name)
        lines += [f"### {name}", "", esc(node["description"]), ""]
        if c:
            sla = c.get("sla") or {}
            fresh = (f" Fraîcheur : `{sla['freshness_column']}` ≥ jour traité − {sla.get('freshness_days', 0)} j."
                     if sla.get("freshness_column") else "")
            lines += [f"Contrat `quality/contracts/{name}.yml` v{c['contract_version']}.{fresh}", ""]
            if c.get("forbidden_columns"):
                lines += [f"Colonnes interdites (RGPD) : {', '.join(c['forbidden_columns'])}.", ""]
        lines += ["| Colonne | Type | Description | Tests dbt | Règles du contrat |", "|---|---|---|---|---|"]
        for col in node["columns"].values():
            cname = col["name"]
            lines.append(f"| `{cname}` | {types.get((name, cname), '')} | {esc(col.get('description'))} "
                         f"| {', '.join(sorted(tests.get((name, cname), [])))} | {contract_rules(c, cname)} |")
        table_tests = tests.get((name, "(table)"))
        if table_tests:
            lines += ["", f"Tests de table : {', '.join(sorted(table_tests))}."]
        lines.append("")
    return "\n".join(lines).rstrip() + "\n"


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--warehouse", default=os.getenv("DUCKDB_PATH"))
    ap.add_argument("--check", action="store_true", help="échoue si docs/data_dictionary.md n'est pas à jour")
    args = ap.parse_args()
    content = render(load_manifest(), load_contracts(), load_types(args.warehouse))
    if args.check:
        current = open(OUT, encoding="utf-8").read() if os.path.exists(OUT) else ""
        if current != content:
            print("docs/data_dictionary.md n'est pas à jour : lancer `python scripts/gen_data_dictionary.py`")
            return 1
        print("docs/data_dictionary.md à jour")
        return 0
    with open(OUT, "w", encoding="utf-8") as f:
        f.write(content)
    print(f"{OUT} généré")
    return 0


if __name__ == "__main__":
    sys.exit(main())
