"""Extrait un petit échantillon cohérent du pack (même arborescence, mêmes formats) pour les tests et la CI.

Le pack complet (~90 Mo) est hors Git ; l'échantillon (quelques centaines de lignes par source) est versionné
dans tests/fixtures/pack_sample/. Cohérence garantie : chaque commande garde toutes ses lignes, chaque
client / produit / magasin référencé est présent. On y force aussi les cas utiles aux règles qualité
(commandes annulées avec retour, commandes sans lignes, clients sans région, opérations CDC D).

Usage : python scripts/make_pack_sample.py [--pack data/pack/neoretail_bigdata_pack] [--out tests/fixtures/pack_sample]
"""
from __future__ import annotations

import argparse
import gzip
import io
import json
import os

import pandas as pd

DAYS = ["2026-08-30", "2026-08-31"]  # jours "quotidiens" de l'échantillon (fin de période du pack)
SEED = 42


def read_csv(pack: str, rel: str) -> pd.DataFrame:
    return pd.read_csv(os.path.join(pack, rel), dtype=str, keep_default_na=False)


def read_jsonl(pack: str, rel: str) -> list[dict]:
    with gzip.open(os.path.join(pack, rel), "rt", encoding="utf-8") as f:
        return [json.loads(line) for line in f]


def _gz_writer(path: str):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    # mtime=0 : fichier identique d'une exécution à l'autre (diff Git propre)
    return io.TextIOWrapper(gzip.GzipFile(path, "wb", mtime=0), encoding="utf-8", newline="")


def write_csv(df: pd.DataFrame, out: str, rel: str) -> None:
    with _gz_writer(os.path.join(out, rel)) as f:
        df.to_csv(f, index=False, lineterminator="\n")


def write_jsonl(rows: list[dict], out: str, rel: str) -> None:
    with _gz_writer(os.path.join(out, rel)) as f:
        for row in rows:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")


def on_days(ts: pd.Series) -> pd.Series:
    return ts.str[:10].isin(DAYS)


def per_day_sample(df: pd.DataFrame, ts_col: str, n: int) -> pd.DataFrame:
    days = df[on_days(df[ts_col])]
    return days.groupby(days[ts_col].str[:10], group_keys=False).sample(n=n, random_state=SEED)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--pack", default="data/pack/neoretail_bigdata_pack")
    ap.add_argument("--out", default="tests/fixtures/pack_sample")
    args = ap.parse_args()
    pack, out = args.pack, args.out

    orders = read_csv(pack, "raw/orders/orders.csv.gz")
    items = read_csv(pack, "raw/orders/order_items.csv.gz")
    returns = read_csv(pack, "raw/returns/returns.csv.gz")
    pos = read_csv(pack, "raw/pos/pos_sales.csv.gz")

    # Retours des jours retenus + quelques retours sur commandes annulées (règle bloquante)
    cancelled = set(orders.loc[orders["status"] == "cancelled", "order_id"])
    # retours datés avant leur commande, sur commandes NON annulées (anomalie "warn" visible en Gold)
    with_order = returns.merge(orders[["order_id", "order_ts", "status"]], on="order_id")
    before_order = with_order[(with_order["return_ts"] < with_order["order_ts"])
                              & (with_order["status"] != "cancelled")][returns.columns]
    s_returns = pd.concat([
        per_day_sample(returns, "return_ts", 40),
        returns[returns["order_id"].isin(cancelled)].head(5),
        before_order.head(5),
    ]).drop_duplicates("return_id")

    # Commandes des jours retenus + commandes liées aux retours + quelques commandes sans lignes
    with_lines = set(items["order_id"])
    s_orders = pd.concat([
        per_day_sample(orders, "order_ts", 120),
        orders[orders["order_id"].isin(s_returns["order_id"])],
        orders[~orders["order_id"].isin(with_lines) & on_days(orders["order_ts"])].head(5),
    ]).drop_duplicates("order_id")
    s_items = items[items["order_id"].isin(s_orders["order_id"])]

    s_pos = per_day_sample(pos, "sale_ts", 120)

    clicks = read_jsonl(pack, "stream/clickstream.jsonl.gz")
    s_clicks = [e for e in clicks if e["event_ts"][:10] in DAYS][:400]

    customers = read_csv(pack, "raw/customers/customers.csv.gz")
    cdc = read_jsonl(pack, "cdc/customer_updates.jsonl.gz")
    referenced = set(s_orders["customer_id"]) | set(s_pos["customer_id"]) | {e["customer_id"] for e in s_clicks}
    s_cdc = [e for e in cdc if e["customer_id"] in referenced][:60]
    s_cdc += [e for e in cdc if e["op"] == "D"][:5]
    referenced |= {e["customer_id"] for e in s_cdc}
    s_customers = pd.concat([
        customers[customers["customer_id"].isin(referenced)],
        customers[customers["region"] == ""].head(3),  # NULL contrôlés du pack
    ]).drop_duplicates("customer_id")

    products = read_csv(pack, "raw/products/products.csv.gz")
    used = (set(s_items["product_id"]) | set(s_pos["product_id"]) | set(s_returns["product_id"])
            | {e["product_id"] for e in s_clicks if e["product_id"]})
    s_products = products[products["product_id"].isin(used)]

    write_csv(s_customers.sort_values("customer_id"), out, "raw/customers/customers.csv.gz")
    write_csv(s_products.sort_values("product_id"), out, "raw/products/products.csv.gz")
    write_csv(read_csv(pack, "raw/stores/stores.csv.gz"), out, "raw/stores/stores.csv.gz")
    write_csv(s_orders.sort_values("order_id"), out, "raw/orders/orders.csv.gz")
    write_csv(s_items.sort_values("order_item_id", key=lambda s: s.astype(int)), out, "raw/orders/order_items.csv.gz")
    write_csv(s_pos.sort_values("sale_id"), out, "raw/pos/pos_sales.csv.gz")
    write_csv(s_returns.sort_values("return_id"), out, "raw/returns/returns.csv.gz")
    write_csv(read_csv(pack, "raw/erp/gl_entries.csv.gz").head(50), out, "raw/erp/gl_entries.csv.gz")
    write_jsonl(s_clicks, out, "stream/clickstream.jsonl.gz")
    write_jsonl(s_cdc, out, "cdc/customer_updates.jsonl.gz")

    for name, n in [("customers", len(s_customers)), ("products", len(s_products)), ("orders", len(s_orders)),
                    ("order_items", len(s_items)), ("pos_sales", len(s_pos)), ("returns", len(s_returns)),
                    ("clickstream", len(s_clicks)), ("customer_updates", len(s_cdc))]:
        print(f"{name:>17} : {n}")


if __name__ == "__main__":
    main()
