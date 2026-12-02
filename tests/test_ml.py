"""Forecast : features sans fuite, diagnostics de saisonnalité, gate MAPE, inférence récursive (sans MLflow)."""
import numpy as np
import pandas as pd
import pytest
from sklearn.dummy import DummyRegressor

import train_forecast
from features import add_features, complete_grid, mape, seasonality_diagnostics
from predict_batch import forecast
from train_forecast import TARGET_MAPE, fit_and_evaluate

CATS = ["Beauty", "Home", "Sports"]


def demand(days=240, seasonal=0.0, noise=0.06, seed=0) -> pd.DataFrame:
    """Demande synthétique : niveau constant + bruit (comme le pack), saisonnalité hebdo optionnelle."""
    rng = np.random.default_rng(seed)
    dates = pd.date_range("2025-01-01", periods=days)
    rows = []
    for i, cat in enumerate(CATS):
        level = 1000 + 200 * i
        weekly = 1 + seasonal * np.sin(2 * np.pi * dates.dayofweek / 7)
        rows.append(pd.DataFrame({"date_day": dates, "category": cat,
                                  "units": level * weekly * (1 + noise * rng.standard_normal(days))}))
    return complete_grid(pd.concat(rows))


def test_mape_ignores_zero_actuals():
    assert mape([100, 0, 200], [110, 5, 180]) == pytest.approx(0.1)


def test_features_have_no_target_leakage():
    df = add_features(demand(60))
    beauty = df[df.category == "Beauty"].reset_index(drop=True)
    assert beauty.loc[10, "lag_1"] == beauty.loc[9, "units"]
    assert beauty.loc[10, "rolling_mean_7"] == pytest.approx(beauty.loc[3:9, "units"].mean())


def test_diagnostics_separate_flat_and_seasonal_demand():
    flat = seasonality_diagnostics(demand())
    seasonal = seasonality_diagnostics(demand(seasonal=0.3))
    assert flat["weekday_ratio_max_min"] < 1.05 and flat["weekday_anova_pvalue"] > 0.01
    assert seasonal["weekday_ratio_max_min"] > 1.3 and seasonal["weekday_anova_pvalue"] < 1e-6


def test_gate_promotes_model_on_flat_noisy_demand():
    res = fit_and_evaluate(demand(), test_days=28, max_iter=100)
    m = res["metrics"]
    assert m["mape_model"] < TARGET_MAPE
    assert m["mape_model"] < m["mape_baseline_naive_j7"]  # le lissage bat le naïf qui recopie le bruit
    assert m["mape_model"] <= m["mape_baseline_moving_avg_28"] + 0.005  # régularisé : au plancher du bruit
    assert res["promoted"]
    assert 0.5 < m["interval_p10_p90_coverage"] <= 1


def test_gate_refuses_model_worse_than_best_baseline(monkeypatch):
    # modèle volontairement mauvais (prédit toujours la même petite valeur) : doit être refusé
    monkeypatch.setattr(train_forecast, "make_model", lambda *a, **k: DummyRegressor(strategy="constant", constant=1))
    assert not fit_and_evaluate(demand(), test_days=28)["promoted"]


def test_recursive_forecast_shape_and_interval_order():
    res = fit_and_evaluate(demand(), test_days=28, max_iter=50)
    models = {"p50": res["model"], **res["quantile_models"]}
    hist = demand()
    as_of = hist.date_day.max() - pd.Timedelta(days=7)
    out = forecast(hist, models, as_of, horizon=7)
    assert len(out) == 7 * len(CATS)
    assert out.date_day.min() == as_of + pd.Timedelta(days=1) and out.horizon_days.max() == 7
    assert (out.predicted_p10 <= out.predicted_units).all() and (out.predicted_units <= out.predicted_p90).all()
    assert (out.forecast_origin == as_of).all()
