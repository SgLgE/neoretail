"""Générateur de données synthétiques NeoRetail (reproductible via --seed).

Produit dans data/raw/ :
  products.csv, customers.csv, stores.csv          (référentiels)
  pos_sales/pos_sales_YYYY-MM-DD.csv               (ventes magasin, 1 fichier/jour)
  returns/returns_YYYY-MM-DD.csv                   (retours logistiques, 1 fichier/jour)
  inventory/inventory_YYYY-MM-DD.csv               (stock fin de journée par magasin x produit)

Des anomalies sont injectées volontairement (~1 %) pour que les règles qualité aient quelque chose à attraper :
doublons, quantités négatives, product_id inconnus, montants manquants.

Usage : python scripts/generate_data.py --start 2026-08-01 --days 60 --seed 42
"""
from __future__ import annotations

import argparse
import math
import os
import random
from datetime import date, timedelta

import numpy as np
import pandas as pd
from faker import Faker

CATEGORIES = {
    "Maison": ["Cuisine", "Déco", "Linge"],
    "High-Tech": ["Audio", "Smartphone", "Accessoires"],
    "Mode": ["Homme", "Femme", "Enfant"],
    "Sport": ["Running", "Fitness", "Outdoor"],
    "Épicerie": ["Boissons", "Snacks", "Bio"],
}
CHANNELS = ["store", "web", "marketplace"]


def gen_products(rng: np.random.Generator, n: int) -> pd.DataFrame:
    rows = []
    for i in range(1, n + 1):
        cat = rng.choice(list(CATEGORIES))
        sub = rng.choice(CATEGORIES[cat])
        price = round(float(rng.lognormal(3.2, 0.8)), 2)
        rows.append({
            "product_id": f"P{i:05d}",
            "product_name": f"{sub} {i}",
            "category": cat,
            "subcategory": sub,
            "brand": f"Brand{rng.integers(1, 40):02d}",
            "unit_price": price,
            "unit_cost": round(price * float(rng.uniform(0.45, 0.75)), 2),
            "is_active": bool(rng.random() > 0.03),
        })
    return pd.DataFrame(rows)


def gen_customers(fake: Faker, rng: np.random.Generator, n: int) -> pd.DataFrame:
    rows = []
    for i in range(1, n + 1):
        rows.append({
            "customer_id": f"C{i:06d}",
            "first_name": fake.first_name(),
            "last_name": fake.last_name(),
            "email": fake.unique.email(),
            "phone": fake.phone_number(),
            "birth_year": int(rng.integers(1950, 2007)),
            "city": fake.city(),
            "postal_code": fake.postcode(),
            "loyalty_tier": rng.choice(["none", "silver", "gold", "platinum"], p=[0.5, 0.3, 0.15, 0.05]),
            "created_at": fake.date_between(start_date="-5y", end_date="-60d").isoformat(),
        })
    return pd.DataFrame(rows)


def gen_stores(fake: Faker, n: int) -> pd.DataFrame:
    return pd.DataFrame([
        {
            "store_id": f"S{i:03d}",
            "store_name": f"NeoRetail {fake.city()}",
            "city": fake.city(),
            "region": fake.region() if hasattr(fake, "region") else fake.state(),
            "surface_m2": int(300 + (i * 137) % 2200),
            "opened_at": fake.date_between(start_date="-15y", end_date="-1y").isoformat(),
        }
        for i in range(1, n + 1)
    ])


def daily_factor(d: date) -> float:
    """Saisonnalité hebdo (week-end plus fort) + légère tendance + bruit : utile pour le forecast."""
    weekly = {0: 0.85, 1: 0.8, 2: 0.9, 3: 0.95, 4: 1.1, 5: 1.45, 6: 1.2}[d.weekday()]
    yearly = 1 + 0.15 * math.sin(2 * math.pi * d.timetuple().tm_yday / 365)
    return weekly * yearly


def gen_pos_day(rng, d, products, customers, stores, base_tickets=900, anomaly_rate=0.01):
    rows = []
    n_tickets = int(rng.poisson(base_tickets * daily_factor(d)))
    prod_ids = products["product_id"].to_numpy()
    prices = dict(zip(products["product_id"], products["unit_price"], strict=True))
    popularity = rng.dirichlet(np.ones(len(prod_ids)) * 0.3)
    for t in range(n_tickets):
        ticket_id = f"T{d:%Y%m%d}-{t:05d}"
        store = rng.choice(stores["store_id"])
        cust = rng.choice(customers["customer_id"]) if rng.random() < 0.6 else ""  # 40 % anonymes
        ts = pd.Timestamp(d) + pd.Timedelta(minutes=int(rng.integers(9 * 60, 20 * 60)))
        for line in range(int(rng.integers(1, 5))):
            pid = rng.choice(prod_ids, p=popularity)
            qty = int(rng.integers(1, 4))
            disc = round(float(rng.choice([0, 0, 0, 0.1, 0.2, 0.3])), 2)
            rows.append({
                "sale_id": f"{ticket_id}-{line}",
                "ticket_id": ticket_id,
                "sold_at": ts.isoformat(),
                "store_id": store,
                "customer_id": cust,
                "product_id": pid,
                "quantity": qty,
                "unit_price": prices[pid],
                "discount_rate": disc,
                "payment_method": rng.choice(["card", "cash", "mobile"], p=[0.7, 0.15, 0.15]),
            })
    df = pd.DataFrame(rows)
    # --- anomalies volontaires ---
    n_bad = max(1, int(len(df) * anomaly_rate))
    idx = rng.choice(df.index, size=n_bad * 4, replace=False)
    a, b, c, e = np.array_split(idx, 4)
    df.loc[a, "quantity"] = -1                      # quantité invalide
    df.loc[b, "product_id"] = "P99999"              # produit inconnu (intégrité référentielle)
    df["unit_price"] = df["unit_price"].astype(object)
    df.loc[c, "unit_price"] = None                  # prix manquant
    df = pd.concat([df, df.loc[e]], ignore_index=True)  # doublons
    return df.sample(frac=1, random_state=int(rng.integers(0, 1e9))).reset_index(drop=True)


def gen_returns_day(rng, d, recent_sales: pd.DataFrame, rate=0.03):
    if recent_sales.empty:
        return pd.DataFrame(columns=["return_id", "sale_id", "product_id", "store_id", "returned_at",
                                     "return_qty", "reason", "condition"])
    sample = recent_sales.sample(frac=rate / 7, random_state=int(rng.integers(0, 1e9)))
    return pd.DataFrame({
        "return_id": [f"R{d:%Y%m%d}-{i:05d}" for i in range(len(sample))],
        "sale_id": sample["sale_id"].values,
        "product_id": sample["product_id"].values,
        "store_id": sample["store_id"].values,
        "returned_at": [(pd.Timestamp(d) + pd.Timedelta(hours=int(h))).isoformat()
                        for h in rng.integers(9, 20, len(sample))],
        "return_qty": [max(1, int(q)) if str(q).lstrip("-").isdigit() else 1 for q in sample["quantity"]],
        "reason": rng.choice(["defective", "wrong_size", "changed_mind", "damaged_in_transit"], len(sample)),
        "condition": rng.choice(["resellable", "damaged"], len(sample), p=[0.7, 0.3]),
    })


def gen_inventory_day(rng, d, products, stores, sales: pd.DataFrame) -> pd.DataFrame:
    """Snapshot de stock fin de journée. ~3 % de ruptures (on_hand = 0) pour le KPI rupture."""
    idx = pd.MultiIndex.from_product([stores["store_id"], products["product_id"]], names=["store_id", "product_id"])
    inv = pd.DataFrame(index=idx).reset_index()
    inv["snapshot_date"] = d.isoformat()
    inv["on_hand_qty"] = rng.poisson(25, len(inv))
    inv.loc[rng.random(len(inv)) < 0.03, "on_hand_qty"] = 0
    inv["reorder_point"] = 8
    return inv


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--start", default="2026-08-01")
    p.add_argument("--days", type=int, default=60)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--out", default="data/raw")
    p.add_argument("--products", type=int, default=500)
    p.add_argument("--customers", type=int, default=5000)
    p.add_argument("--stores", type=int, default=12)
    p.add_argument("--tickets-per-day", type=int, default=900)
    args = p.parse_args()

    rng = np.random.default_rng(args.seed)
    random.seed(args.seed)
    Faker.seed(args.seed)
    fake = Faker("fr_FR")

    os.makedirs(f"{args.out}/pos_sales", exist_ok=True)
    os.makedirs(f"{args.out}/returns", exist_ok=True)
    os.makedirs(f"{args.out}/inventory", exist_ok=True)

    products = gen_products(rng, args.products)
    customers = gen_customers(fake, rng, args.customers)
    stores = gen_stores(fake, args.stores)
    products.to_csv(f"{args.out}/products.csv", index=False)
    customers.to_csv(f"{args.out}/customers.csv", index=False)
    stores.to_csv(f"{args.out}/stores.csv", index=False)

    start = date.fromisoformat(args.start)
    window: list[pd.DataFrame] = []
    for i in range(args.days):
        d = start + timedelta(days=i)
        sales = gen_pos_day(rng, d, products, customers, stores, args.tickets_per_day)
        sales.to_csv(f"{args.out}/pos_sales/pos_sales_{d}.csv", index=False)
        window = (window + [sales])[-7:]
        gen_returns_day(rng, d, pd.concat(window)).to_csv(f"{args.out}/returns/returns_{d}.csv", index=False)
        gen_inventory_day(rng, d, products, stores, sales).to_csv(
            f"{args.out}/inventory/inventory_{d}.csv", index=False)

    print(f"OK : {args.products} produits, {args.customers} clients, {args.stores} magasins, "
          f"{args.days} jours de ventes/retours dans {args.out}/")


if __name__ == "__main__":
    main()
