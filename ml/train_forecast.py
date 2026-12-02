"""Entraînement du forecast de demande omnicanale (unités / jour / catégorie) avec suivi MLflow.

- baselines : naïf saisonnier J-7 (référence à battre) et moyenne mobile 28 j ;
- modèle    : HistGradientBoostingRegressor (prévision ponctuelle) + 2 modèles quantiles (P10, P90) qui donnent
              l'intervalle de prévision, utile pour dimensionner un stock de sécurité ;
- validation temporelle : les N derniers jours en test (jamais de mélange aléatoire sur une série temporelle) ;
- MLflow : paramètres, MAPE modèle vs baselines, couverture de l'intervalle, diagnostics de saisonnalité,
           prévisions de test (CSV), 3 modèles ; enregistrement dans le registry SEULEMENT si le gate passe :
           MAPE < 15 % ET meilleur que le naïf J-7 ET pas plus de 0,5 pt au-dessus de la meilleure baseline.

À propos des données du pack : la demande n'a ni saisonnalité ni tendance (diagnostics loggés). Le meilleur
prédicteur est alors proche du niveau moyen ; le modèle lisse le bruit que le naïf J-7 recopie, d'où un gain
mesurable mais modeste. Le modèle est fortement régularisé (arbres de profondeur 2, feuilles >= 200 lignes) : non
régularisé, il sur-apprend le bruit et fait moins bien que la moyenne mobile (5,3 % contre 4,8 %). Régularisé, il
atteint le plancher du bruit (~4,8 %). La valeur ajoutée réelle est l'intervalle P10-P90 (incertitude quantifiée).

Usage : python train_forecast.py --warehouse /opt/lake/warehouse_dev.duckdb --test-days 28
"""
from __future__ import annotations

import argparse
import json
import os
import tempfile

import pandas as pd
from sklearn.ensemble import HistGradientBoostingRegressor

from features import FEATURES, add_features, load_daily_demand, mape, seasonality_diagnostics

MODEL_NAME = "neoretail_demand_forecast"
TARGET_MAPE = 0.15  # objectif de la grille d'évaluation (< 15 %)
BASELINE_TOLERANCE = 0.005  # le modèle ne doit pas faire plus de 0,5 pt moins bien que la meilleure baseline
# Régularisation forte : la demande du pack est un niveau constant + bruit (cf. diagnostics)
MAX_DEPTH, MIN_SAMPLES_LEAF, L2 = 2, 200, 1.0
QUANTILES = {"p10": 0.1, "p90": 0.9}
SKOPS_TRUSTED = ["sklearn.ensemble._hist_gradient_boosting.predictor.TreePredictor"]


def make_model(loss: str = "squared_error", quantile: float | None = None, max_iter: int = 100,
               learning_rate: float = 0.03) -> HistGradientBoostingRegressor:
    kw = {"quantile": quantile} if loss == "quantile" else {}
    return HistGradientBoostingRegressor(loss=loss, max_iter=max_iter, learning_rate=learning_rate,
                                         max_depth=MAX_DEPTH, min_samples_leaf=MIN_SAMPLES_LEAF,
                                         l2_regularization=L2, random_state=42, **kw)


def fit_and_evaluate(demand: pd.DataFrame, test_days: int = 28, max_iter: int = 100,
                     learning_rate: float = 0.03) -> dict:
    """Entraîne les 3 modèles et les évalue sur les `test_days` derniers jours (sans MLflow : testable)."""
    df = add_features(demand).dropna(subset=FEATURES)
    cutoff = df.date_day.max() - pd.Timedelta(days=test_days)
    train, test = df[df.date_day <= cutoff], df[df.date_day > cutoff].copy()
    if train.empty or test.empty:
        raise ValueError("Pas assez d'historique pour entraîner et évaluer le forecast.")

    model = make_model(max_iter=max_iter, learning_rate=learning_rate).fit(train[FEATURES], train.units)
    quantile_models = {name: make_model("quantile", q, max_iter, learning_rate).fit(train[FEATURES], train.units)
                       for name, q in QUANTILES.items()}

    test["predicted_units"] = model.predict(test[FEATURES])
    for name, m in quantile_models.items():
        test[f"predicted_{name}"] = m.predict(test[FEATURES])
    inside = (test.units >= test.predicted_p10) & (test.units <= test.predicted_p90)

    metrics = {
        "mape_model": mape(test.units, test.predicted_units),
        "mape_baseline_naive_j7": mape(test.units, test.lag_7),
        "mape_baseline_moving_avg_28": mape(test.units, test.rolling_mean_28),
        "interval_p10_p90_coverage": float(inside.mean()),       # attendu ≈ 0,80
        "interval_p10_p90_width_pct": float(((test.predicted_p90 - test.predicted_p10) / test.units).mean()),
    }
    metrics["mape_improvement_vs_naive_pts"] = metrics["mape_baseline_naive_j7"] - metrics["mape_model"]
    for cat, g in test.groupby("category"):
        metrics[f"mape_model__{cat}"] = mape(g.units, g.predicted_units)
    best_baseline = min(metrics["mape_baseline_naive_j7"], metrics["mape_baseline_moving_avg_28"])
    promoted = (metrics["mape_model"] < TARGET_MAPE
                and metrics["mape_model"] < metrics["mape_baseline_naive_j7"]
                and metrics["mape_model"] <= best_baseline + BASELINE_TOLERANCE)
    return {"metrics": metrics, "promoted": promoted, "model": model, "quantile_models": quantile_models,
            "train": train, "test": test, "cutoff": cutoff}


def _log_sklearn(model, name: str, example: pd.DataFrame) -> None:
    import mlflow.sklearn
    try:  # MLflow récent : sérialisation skops, on déclare le type interne (modèle créé par nous)
        mlflow.sklearn.log_model(model, name=name, input_example=example, skops_trusted_types=SKOPS_TRUSTED)
    except TypeError:  # versions sans skops
        mlflow.sklearn.log_model(model, name=name, input_example=example)


def push_metrics(m: dict, promoted: bool) -> None:
    """MAPE modèle vs baselines -> Pushgateway (dashboard SLO, alerte dérive du forecast). Jamais bloquant."""
    try:
        from neoretail.metrics import push
    except ImportError:
        return
    import time
    push("neoretail_ml_train", {
        "neoretail_forecast_mape": [({"model": "hgb"}, m["mape_model"]),
                                    ({"model": "naive_j7"}, m["mape_baseline_naive_j7"]),
                                    ({"model": "moving_avg_28"}, m["mape_baseline_moving_avg_28"])],
        "neoretail_forecast_interval_coverage": m["interval_p10_p90_coverage"],
        "neoretail_forecast_promoted": float(promoted),
        "neoretail_forecast_last_train_timestamp": time.time(),
    })


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--warehouse", default=os.getenv("DUCKDB_PATH", "/opt/lake/warehouse_dev.duckdb"))
    ap.add_argument("--test-days", type=int, default=28)
    ap.add_argument("--max-iter", type=int, default=100)
    ap.add_argument("--learning-rate", type=float, default=0.03)
    args = ap.parse_args()

    import mlflow

    mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "sqlite:///mlflow.db"))
    mlflow.set_experiment("demand_forecast")

    demand = load_daily_demand(args.warehouse)
    diagnostics = seasonality_diagnostics(demand)
    res = fit_and_evaluate(demand, args.test_days, args.max_iter, args.learning_rate)
    m, train, test = res["metrics"], res["train"], res["test"]

    with mlflow.start_run(run_name="hgb_omnichannel_category_daily") as run:
        mlflow.set_tag("mlflow.note.content", (
            "Forecast omnicanal (magasin + en ligne) par catégorie et par jour. Données du pack sans saisonnalité "
            "ni tendance (voir diagnostics_*) : le gain vs naïf J-7 vient du lissage du bruit ; la valeur ajoutée "
            "est l'intervalle P10-P90."))
        mlflow.log_params({
            "model": "HistGradientBoostingRegressor (+ quantiles P10/P90)", "grain": "category x day",
            "demand": "fct_sales + fct_order_lines (hors annulées)", "features": ",".join(FEATURES),
            "test_days": args.test_days, "max_iter": args.max_iter, "learning_rate": args.learning_rate,
            "max_depth": MAX_DEPTH, "min_samples_leaf": MIN_SAMPLES_LEAF, "l2_regularization": L2,
            "train_start": str(train.date_day.min().date()), "cutoff": str(res["cutoff"].date()),
            "n_train_rows": len(train), "n_test_rows": len(test),
        })
        mlflow.log_metrics(m)
        mlflow.log_metrics({f"diagnostics_{k}": v for k, v in diagnostics.items()})
        mlflow.set_tag("promoted", str(res["promoted"]).lower())

        with tempfile.TemporaryDirectory() as tmp:
            test[["date_day", "category", "units", "predicted_units", "predicted_p10", "predicted_p90",
                  "lag_7", "rolling_mean_28"]].to_csv(f"{tmp}/test_predictions.csv", index=False)
            with open(f"{tmp}/seasonality_diagnostics.json", "w") as f:
                json.dump(diagnostics, f, indent=2)
            mlflow.log_artifacts(tmp, artifact_path="evaluation")

        example = test[FEATURES].head(3)
        _log_sklearn(res["model"], "model", example)
        for name, qm in res["quantile_models"].items():
            _log_sklearn(qm, f"model_{name}", example)

        print("Diagnostics :", json.dumps({k: round(v, 4) for k, v in diagnostics.items()}))
        print(f"MAPE naïf J-7          : {m['mape_baseline_naive_j7']:.2%}")
        print(f"MAPE moyenne mobile 28 : {m['mape_baseline_moving_avg_28']:.2%}")
        print(f"MAPE modèle            : {m['mape_model']:.2%}  (objectif < {TARGET_MAPE:.0%})")
        print(f"Intervalle P10-P90     : couverture {m['interval_p10_p90_coverage']:.0%} (attendu ~80 %), "
              f"largeur {m['interval_p10_p90_width_pct']:.1%}")

        push_metrics(m, res["promoted"])

        # Gate qualité : registry seulement si le modèle bat l'objectif ET la baseline naïve
        if res["promoted"]:
            try:
                mlflow.register_model(f"runs:/{run.info.run_id}/model", MODEL_NAME)
                print(f"Modèle promu dans le registry : {MODEL_NAME} (run {run.info.run_id})")
            except Exception as exc:  # registry indisponible
                print(f"Registry non disponible ({exc.__class__.__name__}) : modèle loggé dans le run seulement")
        else:
            print("Modèle NON promu (objectif, naïf J-7 ou meilleure baseline non respectés)")


if __name__ == "__main__":
    main()
