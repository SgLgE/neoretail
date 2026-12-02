"""Dataset du forecast : demande journalière OMNICANALE (unités) par catégorie, depuis Gold.

Demande = unités vendues en magasin (fct_sales) + unités commandées en ligne hors commandes annulées
(fct_order_lines). Grain : catégorie x jour (6 séries).
"""
from __future__ import annotations

import duckdb
import numpy as np
import pandas as pd

QUERY = """
with units as (
    select date_key, product_key, quantity from gold.fct_sales
    union all
    select date_key, product_key, quantity from gold.fct_order_lines where not is_cancelled
)
select d.date_day, p.category, sum(u.quantity) as units
from units u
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
        df = con.execute(QUERY).df()
    return complete_grid(df)


def complete_grid(df: pd.DataFrame) -> pd.DataFrame:
    """Grille complète date x catégorie (jour sans vente = 0 unité)."""
    df = df.copy()
    df["date_day"] = pd.to_datetime(df["date_day"])
    full = pd.MultiIndex.from_product(
        [pd.date_range(df.date_day.min(), df.date_day.max()), sorted(df.category.unique())],
        names=["date_day", "category"])
    out = df.set_index(["date_day", "category"]).reindex(full, fill_value=0).reset_index()
    out["units"] = out["units"].astype(float)
    return out


def add_features(df: pd.DataFrame) -> pd.DataFrame:
    df = df.sort_values(["category", "date_day"]).copy()
    g = df.groupby("category")["units"]
    for lag in LAGS:
        df[f"lag_{lag}"] = g.shift(lag)
    # moyennes mobiles calculées sur la série décalée d'1 jour -> aucune fuite de la cible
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


def seasonality_diagnostics(df: pd.DataFrame) -> dict[str, float]:
    """Preuves chiffrées (loggées dans MLflow) de l'absence de saisonnalité / tendance de la demande.

    - ratios max/min des moyennes par jour de semaine et par mois (≈ 1 => pas de saisonnalité) ;
    - p-value ANOVA jour de semaine (> 0,05 => pas d'effet significatif) ;
    - autocorrélations lag 1 et 7 de la demande totale (≈ 0 => pas de mémoire exploitable) ;
    - pente de tendance relative (% de la moyenne par an) ;
    - coefficient de variation par catégorie = niveau de bruit, plancher de MAPE atteignable.
    """
    from scipy import stats

    total = df.groupby("date_day")["units"].sum()
    by_dow = total.groupby(total.index.dayofweek)
    by_month = total.groupby(total.index.month).mean()
    slope = np.polyfit(np.arange(len(total)), total.values, 1)[0]
    cv = df.groupby("category")["units"].agg(lambda s: s.std() / s.mean()).mean()
    return {
        "weekday_ratio_max_min": float(by_dow.mean().max() / by_dow.mean().min()),
        "month_ratio_max_min": float(by_month.max() / by_month.min()),
        "weekday_anova_pvalue": float(stats.f_oneway(*[g.values for _, g in by_dow]).pvalue),
        "autocorr_lag1": float(total.autocorr(1)),
        "autocorr_lag7": float(total.autocorr(7)),
        "trend_pct_per_year": float(slope * 365 / total.mean()),
        "noise_cv_per_category": float(cv),
    }
