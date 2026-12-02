"""Job d'inférence batch : prévision J+1..J+H par catégorie -> gold.forecast_demand (publiée pour la BI).

- modèle : dernière version du registry MLflow (modèle promu par le gate), sinon dernier run promu ;
  les modèles quantiles P10/P90 du même run donnent l'intervalle de prévision ;
- --as-of : date d'origine de la prévision (défaut : dernier jour connu). Une origine passée (ex. 2026-08-24)
  permet de comparer prévision et réalisé dans le dashboard ;
- prévision récursive : chaque jour prédit alimente les lags du jour suivant ;
- idempotent : les prévisions d'une même origine sont remplacées.

Usage : python predict_batch.py --horizon 7 [--as-of 2026-08-24] [--run-id <id>]
"""
from __future__ import annotations

import argparse
import os
from datetime import UTC, datetime

import pandas as pd

from features import FEATURES, add_features, load_daily_demand

MODEL_NAME = "neoretail_demand_forecast"
TABLE = "gold.forecast_demand"


def forecast(history: pd.DataFrame, models: dict, as_of: pd.Timestamp, horizon: int) -> pd.DataFrame:
    """Prévisions récursives à partir de l'historique <= as_of. models = {"p50": m, "p10": m, "p90": m}."""
    history = history[history.date_day <= as_of][["date_day", "category", "units"]].copy()
    categories = sorted(history.category.unique())
    preds = []
    for step in range(1, horizon + 1):
        day = as_of + pd.Timedelta(days=step)
        future = pd.DataFrame({"date_day": day, "category": categories, "units": float("nan")})
        frame = add_features(pd.concat([history, future], ignore_index=True))
        row = frame[frame.date_day == day].sort_values("category")
        out = pd.DataFrame({"date_day": day, "category": row.category.values, "horizon_days": step})
        for name, model in models.items():
            out[f"predicted_{name}"] = model.predict(row[FEATURES]).clip(min=0).round()
        # garde-fou : intervalle ordonné même si les quantiles se croisent localement
        out["predicted_p10"] = out[["predicted_p10", "predicted_p50"]].min(axis=1)
        out["predicted_p90"] = out[["predicted_p90", "predicted_p50"]].max(axis=1)
        done = out.rename(columns={"predicted_p50": "units"})[["date_day", "category", "units"]]
        history = pd.concat([history, done], ignore_index=True)
        preds.append(out)
    res = pd.concat(preds, ignore_index=True).rename(columns={"predicted_p50": "predicted_units"})
    res.insert(0, "forecast_origin", as_of)
    return res


def resolve_run_id(explicit: str | None) -> str:
    """Run du modèle à servir : registry (version la plus récente) > dernier run promu > erreur."""
    import mlflow
    from mlflow.tracking import MlflowClient

    if explicit:
        return explicit
    try:
        versions = MlflowClient().search_model_versions(f"name = '{MODEL_NAME}'")
        if versions:
            return max(versions, key=lambda v: int(v.version)).run_id
    except Exception as exc:  # registry indisponible
        print(f"Registry indisponible ({exc.__class__.__name__}) : recherche du dernier run promu")
    runs = mlflow.search_runs(experiment_names=["demand_forecast"], filter_string="tags.promoted = 'true'",
                              order_by=["start_time DESC"], max_results=1)
    if runs.empty:
        raise SystemExit("Aucun modèle promu : lancez d'abord train_forecast.py (gate MAPE < 15 %)")
    return runs.iloc[0].run_id


def model_uris(run_id: str) -> dict[str, str]:
    """URI des modèles loggés par un run. MLflow 3 : les modèles sont des « logged models » (models:/m-...),
    plus des artefacts du run ; `runs:/<run>/model` n'existe plus (et bloque au téléchargement)."""
    import mlflow

    exp = mlflow.get_experiment_by_name("demand_forecast")
    logged = mlflow.search_logged_models(experiment_ids=[exp.experiment_id],
                                         filter_string=f"source_run_id = '{run_id}'", output_format="list")
    uris = {m.name: f"models:/{m.model_id}" for m in logged}
    missing = {"model", "model_p10", "model_p90"} - set(uris)
    if missing:
        raise SystemExit(f"Run {run_id} incomplet : modèles absents {sorted(missing)}")
    return uris


def write(warehouse: str, out: pd.DataFrame) -> None:
    import duckdb

    with duckdb.connect(warehouse) as con:
        con.execute("create schema if not exists gold")
        existing = [r[0] for r in con.execute(
            "select column_name from information_schema.columns where table_schema = 'gold' "
            "and table_name = 'forecast_demand' order by ordinal_position").fetchall()]
        if existing and existing != list(out.columns):  # schéma versionné : ancienne table remplacée
            con.execute(f"drop table {TABLE}")
        con.execute(f"create table if not exists {TABLE} as select * from out limit 0")
        con.execute(f"delete from {TABLE} where forecast_origin = (select max(forecast_origin) from out)")
        con.execute(f"insert into {TABLE} select * from out")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--warehouse", default=os.getenv("DUCKDB_PATH", "/opt/lake/warehouse_dev.duckdb"))
    ap.add_argument("--horizon", type=int, default=7)
    ap.add_argument("--as-of", help="origine de la prévision AAAA-MM-JJ (défaut : dernier jour connu)")
    ap.add_argument("--run-id", default=os.getenv("FORECAST_RUN_ID"))
    args = ap.parse_args()

    import mlflow
    import mlflow.sklearn

    mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "sqlite:///mlflow.db"))
    run_id = resolve_run_id(args.run_id)
    uris = model_uris(run_id)
    models = {name: mlflow.sklearn.load_model(uris[path])
              for name, path in [("p50", "model"), ("p10", "model_p10"), ("p90", "model_p90")]}

    history = load_daily_demand(args.warehouse)
    as_of = pd.Timestamp(args.as_of) if args.as_of else history.date_day.max()
    out = forecast(history, models, as_of, args.horizon)
    out["run_id"] = run_id
    out["predicted_at"] = datetime.now(UTC).isoformat()
    write(args.warehouse, out)
    print(f"{len(out)} prévisions (origine {as_of.date()}, run {run_id}) écrites dans {TABLE}")
    print(out.pivot(index="date_day", columns="category", values="predicted_units"))


if __name__ == "__main__":
    main()
