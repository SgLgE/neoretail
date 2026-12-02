"""Vérification de bout en bout de la plateforme (à lancer dans le conteneur Airflow : `make e2e-check`).

Affiche, couche par couche, ce qui permet de dire "ça marche" :
  1. Bronze : lignes par table Delta (batch + clickstream), attendu du pack après effacements RGPD,
     aucun client effacé restant (droit à l'effacement, src/neoretail/rgpd.py) ;
  2. Silver/Gold (DuckDB) : lignes par table, quarantaine, derniers KPI ;
  3. Qualité : dernier rapport Great Expectations (contrats OK / KO, couverture Gold) ;
  4. Serving : tables publiées dans Postgres pour Metabase.
Code retour 1 si une vérification bloquante échoue.
"""
from __future__ import annotations

import glob
import json
import os
import sys

import duckdb
from deltalake import DeltaTable

from neoretail.config import settings
from neoretail.ingest import SOURCES, read_source
from neoretail.rgpd import erased_customers

EXPECTED = {"customers": 100_000, "products": 20_000, "stores": 200, "orders": 500_000, "order_items": 1_000_000,
            "pos_sales": 500_000, "returns": 100_000, "gl_entries": 100_000, "customer_updates": 50_000}
CLICKSTREAM_TOTAL = 1_000_000
REPORTS_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "quality", "reports")
ok = True


def check(cond: bool, msg: str, blocking: bool = True) -> None:
    global ok
    print(f"  [{'OK' if cond else ('KO' if blocking else '..')}] {msg}")
    ok &= cond or not blocking


def consumer_metric(name: str) -> int | None:
    """Compteur Prometheus du consumer streaming (joignable sur le réseau Docker), None si injoignable."""
    import urllib.request
    try:
        body = urllib.request.urlopen(os.getenv("CONSUMER_METRICS_URL", "http://consumer:8000/metrics"),
                                      timeout=3).read().decode()
    except OSError:
        return None
    for line in body.splitlines():
        if line.startswith(name + " "):
            return int(float(line.split()[1]))
    return None


def dlq_messages() -> int | None:
    """Messages dans le topic DLQ (offsets Redpanda via Prometheus : persistant, contrairement au compteur
    du consumer remis à zéro à chaque redémarrage). Repli : compteur du consumer."""
    import json
    import urllib.parse
    import urllib.request
    q = urllib.parse.urlencode({"query": 'sum(redpanda_kafka_max_offset{redpanda_topic="clickstream.events.dlq"})'})
    try:
        url = os.getenv("PROMETHEUS_URL", "http://prometheus:9090") + "/api/v1/query?" + q
        res = json.load(urllib.request.urlopen(url, timeout=3))["data"]["result"]
        if res:
            return int(float(res[0]["value"][1]))
    except OSError:
        pass
    return consumer_metric("clickstream_dlq_total")


def expected_after_erasure() -> dict[str, int]:
    """Attendu du pack moins les effacements RGPD, calculé depuis la source (clients avec op = 'D' dans le CDC)."""
    cdc = read_source("customer_updates")
    erased_ids = set(cdc.loc[cdc["op"] == "D", "customer_id"])
    customers = read_source("customers")
    expected = dict(EXPECTED)
    expected["customers"] -= int(customers["customer_id"].isin(erased_ids).sum())
    expected["customer_updates"] -= int(((cdc["op"] != "D") & cdc["customer_id"].isin(erased_ids)).sum())
    return expected


def bronze() -> None:
    print("1. Bronze (Delta sur", settings.lake_root, ")")
    expected = expected_after_erasure()
    erased = set(erased_customers())
    print(f"  RGPD : {len(erased)} client(s) effacé(s) -> attendu customers {expected['customers']}, "
          f"customer_updates {expected['customer_updates']}")
    for table in [*SOURCES, "clickstream"]:
        try:
            dt = DeltaTable(settings.table_uri("bronze", table), storage_options=settings.storage_options)
        except Exception as exc:  # table absente
            check(False, f"{table:<17} absente ({type(exc).__name__})")
            continue
        df = dt.to_pyarrow_dataset()
        n = df.count_rows()
        if table == "clickstream":
            dlq = dlq_messages()
            n_ids = len(df.to_table(columns=["event_id"]).column(0).unique())
            detail = f"{n_ids} event_id distincts, {n - n_ids} doublon(s) at-least-once (dédoublonnés en Silver)"
            if dlq is not None:
                detail += f" ; + {dlq} en DLQ = {n_ids + dlq} / {CLICKSTREAM_TOTAL} rejoués"
            # aucune perte : chaque message rejoué est soit en Bronze, soit en DLQ
            complete = dlq is None or n_ids + dlq >= CLICKSTREAM_TOTAL
            check(n > 0 and complete, f"{table:<17} {n:>9} événements : {detail}")
            left = _erased_left(df, erased)
            # non bloquant : un rejeu peut réintroduire des événements de clients effacés ; purgés au run suivant
            # (< 24 h), et Silver les anonymise de toute façon (macro dbt forget_erased)
            check(left == 0, f"{'':<17} RGPD : {left} événement(s) de clients effacés en attente de purge",
                  blocking=False)
        elif SOURCES[table].is_referential:
            snapshots = len(set(df.to_table(columns=["_partition_date"]).column(0).to_pylist()))
            per_snapshot = n // max(snapshots, 1)
            check(per_snapshot == expected[table],
                  f"{table:<17} {per_snapshot:>9} lignes x {snapshots} snapshot(s) (attendu {expected[table]})")
        else:
            check(n == expected[table], f"{table:<17} {n:>9} lignes (attendu {expected[table]})")
        if table in ("customers", "orders", "pos_sales"):
            left = _erased_left(df, erased)
            check(left == 0, f"{'':<17} RGPD : {left} ligne(s) rattachée(s) à un client effacé")


def _erased_left(dataset, erased: set[str]) -> int:
    hashes = dataset.to_table(columns=["customer_id_hash"]).column(0).to_pylist()
    return sum(1 for h in hashes if h in erased)


def warehouse() -> None:
    path = os.getenv("DUCKDB_PATH", "/opt/lake/warehouse_dev.duckdb")
    print("2. Silver / Gold (", path, ")")
    try:
        con = duckdb.connect(path, read_only=True)
    except duckdb.Error as exc:
        check(False, f"warehouse illisible (un dbt build est peut-être en cours) : {exc}")
        return
    with con:
        tables = con.execute("select table_schema, table_name from information_schema.tables "
                         "where table_schema in ('silver', 'gold') order by 1, 2").fetchall()
        check(len([t for t in tables if t[0] == "gold"]) >= 12, f"{len(tables)} tables Silver/Gold")
        for schema, name in tables:
            if schema == "gold":
                print(f"       gold.{name:<22} {con.execute(f'select count(*) from gold.{name}').fetchone()[0]:>9}")
        for source, issue, n in con.execute("select source_table, dq_issue, count(*) from silver.dq_quarantine "
                                        "group by all order by 1").fetchall():
            print(f"       quarantaine {source}/{issue} : {n}")
        last = con.execute("select date_day, revenue, n_online_orders, avg_basket_online, return_rate, conversion_rate "
                       "from gold.kpi_daily order by date_day desc limit 1").fetchone()
        check(last is not None, f"dernier kpi_daily : {last}")
        web = con.execute("select count(*) from gold.fct_web_funnel_daily").fetchone()[0]
        check(web > 0, f"fct_web_funnel_daily : {web} lignes (clickstream arrivé jusqu'à Gold)")


def quality() -> None:
    print("3. Qualité (dernier rapport GE)")
    reports = sorted(glob.glob(os.path.join(REPORTS_DIR, "quality_*.json")), key=os.path.getmtime)
    if not reports:
        check(False, "aucun rapport : la tâche quality_checks n'a pas encore tourné")
        return
    with open(reports[-1]) as f:
        rep = json.load(f)
    ko = [d["dataset"] for d in rep["datasets"] if not d["success"]]
    check(not ko, f"{os.path.basename(reports[-1])} : {len(rep['datasets']) - len(ko)}/{len(rep['datasets'])} "
                  f"contrats OK {ko if ko else ''}")
    check(rep.get("gold_coverage", 0) > 0.8, f"couverture Gold {rep.get('gold_coverage', 0):.0%} (objectif > 80 %)")


def serving() -> None:
    print("4. Serving Postgres (Metabase)")
    url = os.getenv("SERVING_DB_URL")
    if not url:
        check(False, "SERVING_DB_URL absent", blocking=False)
        return
    from sqlalchemy import create_engine, text
    with create_engine(url).connect() as pg:
        rows = pg.execute(text("select table_name from information_schema.tables where table_schema = 'gold'")).all()
    check(len(rows) >= 12, f"{len(rows)} tables publiées dans serving.gold")


if __name__ == "__main__":
    for step in (bronze, warehouse, quality, serving):
        try:
            step()
        except Exception as exc:
            check(False, f"{step.__name__} : {type(exc).__name__}: {exc}")
    print("RÉSULTAT :", "OK" if ok else "KO")
    sys.exit(0 if ok else 1)
