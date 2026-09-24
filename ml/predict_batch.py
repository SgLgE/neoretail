"""Job d'inférence batch : prévision J+1..J+H par catégorie -> gold.forecast_demand (+ Delta en Gold).

Prévision récursive : chaque jour prédit alimente les lags du jour suivant.
Usage : python predict_batch.py --horizon 7 [--model-uri models:/neoretail_demand_forecast/latest]
"""
from __future__ import annotations

import argparse
import os
from datetime import datetime, timezone

import duckdb
import mlflow
import mlflow.sklearn
import pandas as pd

from features import FEATURES, add_features, load_daily_demand


def latest_run_model_uri() -> str:
    runs = mlflow.search_runs(experiment_names=["demand_forecast"], order_by=["start_time DESC"], max_results=1)
    if runs.empty:
        raise SystemExit("Aucun run MLflow : lancez d'abord train_forecast.py")
    return f"runs:/{runs.iloc[0].run_id}/model"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--warehouse", default=os.getenv("DUCKDB_PATH", "/opt/lake/warehouse_dev.duckdb"))
    ap.add_argument("--horizon", type=int, default=7)
    ap.add_argument("--model-uri", default=os.getenv("FORECAST_MODEL_URI"))
    args = ap.parse_args()

    mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "sqlite:///mlflow.db"))
    model_uri = args.model_uri or latest_run_model_uri()
    model = mlflow.sklearn.load_model(model_uri)

    history = load_daily_demand(args.warehouse)
    last_day = history.date_day.max()
    preds = []
    for step in range(1, args.horizon + 1):
        day = last_day + pd.Timedelta(days=step)
        future = pd.DataFrame({"date_day": day, "category": sorted(history.category.unique()), "units": None})
        frame = add_features(pd.concat([history, future], ignore_index=True))
        row = frame[frame.date_day == day]
        yhat = model.predict(row[FEATURES]).clip(min=0).round()
        future["units"] = yhat
        history = pd.concat([history, future], ignore_index=True)
        preds.append(future.rename(columns={"units": "predicted_units"}))

    out = pd.concat(preds)
    out["model_uri"] = model_uri
    out["predicted_at"] = datetime.now(timezone.utc).isoformat()

    with duckdb.connect(args.warehouse) as con:
        con.sql("create schema if not exists gold")
        con.sql("create table if not exists gold.forecast_demand as select * from out limit 0")
        # idempotent : on remplace les prévisions des jours recalculés
        con.sql("delete from gold.forecast_demand where date_day in (select date_day from out)")
        con.sql("insert into gold.forecast_demand select * from out")
    print(out.pivot(index="date_day", columns="category", values="predicted_units"))


if __name__ == "__main__":
    main()
