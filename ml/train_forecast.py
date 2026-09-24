"""Entraînement du forecast de demande (unités/jour/catégorie) avec suivi MLflow.

- baseline : naïf saisonnier (valeur J-7)  -> référence à battre
- modèle   : HistGradientBoostingRegressor sur lags + calendrier
- validation temporelle : les N derniers jours en test (jamais de shuffle sur une série temporelle)
- MLflow : params, MAPE baseline vs modèle, modèle loggé + enregistré (registry) si objectif atteint

Usage : python train_forecast.py --warehouse /opt/lake/warehouse_dev.duckdb --test-days 14
"""
from __future__ import annotations

import argparse
import os

import mlflow
import pandas as pd
import mlflow.sklearn
from sklearn.ensemble import HistGradientBoostingRegressor

from features import FEATURES, add_features, load_daily_demand, mape

MODEL_NAME = "neoretail_demand_forecast"
TARGET_MAPE = 0.15  # objectif de la grille d'évaluation (< 15 %)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--warehouse", default=os.getenv("DUCKDB_PATH", "/opt/lake/warehouse_dev.duckdb"))
    ap.add_argument("--test-days", type=int, default=14)
    ap.add_argument("--max-iter", type=int, default=300)
    ap.add_argument("--learning-rate", type=float, default=0.05)
    args = ap.parse_args()

    mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "sqlite:///mlflow.db"))
    mlflow.set_experiment("demand_forecast")

    df = add_features(load_daily_demand(args.warehouse)).dropna(subset=FEATURES)
    cutoff = df.date_day.max() - pd.Timedelta(days=args.test_days)
    train, test = df[df.date_day <= cutoff], df[df.date_day > cutoff]
    if train.empty or test.empty:
        raise SystemExit("Pas assez d'historique : générez au moins ~45 jours de données.")

    with mlflow.start_run(run_name="hgb_category_daily") as run:
        mlflow.log_params({
            "model": "HistGradientBoostingRegressor", "grain": "category x day",
            "features": ",".join(FEATURES), "test_days": args.test_days,
            "max_iter": args.max_iter, "learning_rate": args.learning_rate,
            "train_start": str(train.date_day.min().date()), "cutoff": str(cutoff.date()),
        })

        baseline_mape = mape(test.units, test.lag_7)

        model = HistGradientBoostingRegressor(max_iter=args.max_iter, learning_rate=args.learning_rate,
                                              random_state=42)
        model.fit(train[FEATURES], train.units)
        model_mape = mape(test.units, model.predict(test[FEATURES]))

        mlflow.log_metrics({
            "mape_baseline_seasonal_naive": baseline_mape,
            "mape_model": model_mape,
            "mape_improvement_pts": baseline_mape - model_mape,
        })
        log_kwargs = {"name": "model", "input_example": test[FEATURES].head(3)}
        try:  # MLflow récent : sérialisation skops, on déclare le type interne (modèle créé par nous)
            mlflow.sklearn.log_model(model, **log_kwargs, skops_trusted_types=[
                "sklearn.ensemble._hist_gradient_boosting.predictor.TreePredictor"])
        except TypeError:  # versions sans skops
            mlflow.sklearn.log_model(model, **log_kwargs)

        print(f"MAPE baseline (J-7) : {baseline_mape:.1%}")
        print(f"MAPE modèle         : {model_mape:.1%}  (objectif < {TARGET_MAPE:.0%})")

        # Gate qualité : on n'enregistre en registry que si le modèle bat la baseline ET l'objectif
        if model_mape < TARGET_MAPE and model_mape < baseline_mape:
            try:
                mlflow.register_model(f"runs:/{run.info.run_id}/model", MODEL_NAME)
                print(f"Modèle enregistré : {MODEL_NAME}")
            except Exception as exc:  # registry indisponible
                print(f"Registry non disponible ({exc.__class__.__name__}) : modèle loggé dans le run seulement")
        else:
            print("Modèle NON promu (objectif ou baseline non battus)")


if __name__ == "__main__":
    main()
