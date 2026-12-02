"""Mesure des SLO (docs/slo.md) depuis Prometheus -> tableau Markdown (stdout + reports/slo_<date>.md).

Usage : python scripts/slo_report.py [--prometheus http://localhost:9090] [--window 24h]
Code retour : 1 si un SLO mesuré est violé (utilisable en CI / démo), 0 sinon. Un SLI sans donnée = « n/d ».
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.parse
import urllib.request
from datetime import UTC, datetime

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def query(base: str, expr: str) -> list[dict]:
    url = f"{base.rstrip('/')}/api/v1/query?" + urllib.parse.urlencode({"query": expr})
    with urllib.request.urlopen(url, timeout=10) as resp:
        body = json.load(resp)
    if body.get("status") != "success":
        raise RuntimeError(f"requête Prometheus en échec : {expr}")
    return body["data"]["result"]


def scalar(base: str, expr: str) -> float | None:
    res = query(base, expr)
    return float(res[0]["value"][1]) if res else None


def slos(window: str) -> list[dict]:
    """(SLO, cible, expression PromQL, comparaison, seuil, format)."""
    w = window
    return [
        {"slo": "1 · Fraîcheur Gold", "target": "dernier run complet < 26 h", "expr": "slo:gold_freshness:hours",
         "ok": lambda v: v < 26, "fmt": lambda v: f"{v:.1f} h"},
        {"slo": "2 · Latence streaming p95", "target": "< 60 s",
         "expr": f"quantile_over_time(0.95, clickstream_end_to_end_latency_seconds[{w}])",
         "ok": lambda v: v < 60, "fmt": lambda v: f"{v:.1f} s"},
        {"slo": "3 · Complétude (bloquante)", "target": "≥ 99 %",
         "expr": 'min(neoretail_completeness_ratio{severity="error"})',
         "ok": lambda v: v >= 0.99, "fmt": lambda v: f"{v:.2%}"},
        {"slo": "3 · Complétude retours (warn)", "target": "≥ 95 %",
         "expr": 'min(neoretail_completeness_ratio{severity="warn"})',
         "ok": lambda v: v >= 0.95, "fmt": lambda v: f"{v:.2%}"},
        {"slo": "4 · Qualité : règles bloquantes", "target": "100 %", "expr": "neoretail_quality_success",
         "ok": lambda v: v == 1, "fmt": lambda v: "OK" if v == 1 else "KO"},
        {"slo": "4 · Couverture contrats Gold", "target": "> 80 %", "expr": "neoretail_quality_gold_coverage",
         "ok": lambda v: v > 0.8, "fmt": lambda v: f"{v:.0%}"},
        {"slo": "5 · Disponibilité consumer", "target": "≥ 99 %",
         "expr": f'avg_over_time(up{{job="clickstream-consumer"}}[{w}])',
         "ok": lambda v: v >= 0.99, "fmt": lambda v: f"{v:.2%}"},
        {"slo": "6 · Part DLQ", "target": "< 2 %",
         "expr": f"increase(clickstream_dlq_total[{w}]) / clamp_min(increase(clickstream_messages_total[{w}])"
                 f" + increase(clickstream_dlq_total[{w}]), 1)",
         "ok": lambda v: v < 0.02, "fmt": lambda v: f"{v:.2%}"},
        {"slo": "ML · MAPE forecast", "target": "< 15 % et < naïf J-7",
         "expr": 'neoretail_forecast_mape{model="hgb"}', "ok": lambda v: v < 0.15, "fmt": lambda v: f"{v:.2%}"},
    ]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--prometheus", default=os.getenv("PROMETHEUS_URL", "http://localhost:9090"))
    ap.add_argument("--window", default="24h", help="fenêtre de mesure des SLI glissants (ex. 1h, 24h, 7d)")
    args = ap.parse_args()

    now = datetime.now(UTC)
    rows, violated = [], 0
    for s in slos(args.window):
        try:
            v = scalar(args.prometheus, s["expr"])
        except Exception as exc:
            sys.exit(f"Prometheus injoignable ({exc}) : lancer `make up` (profil obs)")
        if v is None or v != v:  # absent ou NaN
            status, shown = "n/d", "—"
        else:
            ok = s["ok"](v)
            violated += not ok
            status, shown = ("✅ respecté" if ok else "❌ violé"), s["fmt"](v)
        rows.append(f"| {s['slo']} | {s['target']} | {shown} | {status} |")
    firing = query(args.prometheus, 'ALERTS{alertstate="firing"}')  # règles Prometheus (aucune : Grafana)

    out = [f"# Mesure des SLO — {now:%Y-%m-%d %H:%M} UTC (fenêtre {args.window})", "",
           "| SLO | Cible | Mesuré | Statut |", "|---|---|---|---|", *rows, "",
           f"SLO violés : {violated}. Alertes actives : Grafana > Alerting (http://localhost:3001/alerting/list)"
           f"{f', Prometheus : {len(firing)}' if firing else ''}.", ""]
    text = "\n".join(out)
    print(text)
    os.makedirs(os.path.join(ROOT, "reports"), exist_ok=True)
    path = os.path.join(ROOT, "reports", f"slo_{now:%Y-%m-%d}.md")
    with open(path, "w", encoding="utf-8") as f:
        f.write(text)
    print(f"Rapport écrit : {path}")
    return 1 if violated else 0


if __name__ == "__main__":
    sys.exit(main())
