"""Construction du dataset de forecast : demande journalière (unités) par catégorie, depuis Gold."""
from __future__ import annotations

import duckdb
import numpy as np
import pandas as pd

QUERY = """
select d.date_day, p.category, sum(f.quantity) as units
from gold.fct_sales f
join gold.dim_date d using (date_key)
join gold.dim_product p using (product_key)
group by 1, 2
order by 1, 2
"""

LAGS = [1, 7, 14]
FEATURES = ["day_of_week", "is_weekend", "day_of_year_sin", "day_of_year_cos",
            *[f"lag_{n}" for n in LAGS], "rolling_mean_7", "rolling_mean_28", "category_code"]


def load_daily_demand(warehouse: str) -> pd.DataFrame:
    with duckdb.connect(warehouse, read_only=True) as con:
        df = con.sql(QUERY).df()
    df["date_day"] = pd.to_datetime(df["date_day"])
    # grille complète date x catégorie (jours sans vente = 0)
    full = pd.MultiIndex.from_product(
        [pd.date_range(df.date_day.min(), df.date_day.max()), sorted(df.category.unique())],
        names=["date_day", "category"])
    return df.set_index(["date_day", "category"]).reindex(full, fill_value=0).reset_index()


def add_features(df: pd.DataFrame) -> pd.DataFrame:
    df = df.sort_values(["category", "date_day"]).copy()
    g = df.groupby("category")["units"]
    for lag in LAGS:
        df[f"lag_{lag}"] = g.shift(lag)
    # rolling calculées sur la série décalée d'1 jour -> pas de fuite de la cible
    df["rolling_mean_7"] = g.transform(lambda s: s.shift(1).rolling(7).mean())
    df["rolling_mean_28"] = g.transform(lambda s: s.shift(1).rolling(28, min_periods=7).mean())
    df["day_of_week"] = df.date_day.dt.dayofweek
    df["is_weekend"] = (df.day_of_week >= 5).astype(int)
    doy = df.date_day.dt.dayofyear
    df["day_of_year_sin"] = np.sin(2 * np.pi * doy / 365.25)
    df["day_of_year_cos"] = np.cos(2 * np.pi * doy / 365.25)
    df["category_code"] = df.category.astype("category").cat.codes
    return df


def mape(y_true, y_pred) -> float:
    y_true, y_pred = np.asarray(y_true, float), np.asarray(y_pred, float)
    mask = y_true > 0
    return float(np.mean(np.abs((y_true[mask] - y_pred[mask]) / y_true[mask])))
