"""Publication des SLI des jobs batch (qualité, batch, ML) vers le Prometheus Pushgateway.

Les jobs batch ne vivent pas assez longtemps pour être scrapés : ils poussent leurs métriques au Pushgateway
(PUSHGATEWAY_URL, ex. http://pushgateway:9091), que Prometheus scrape. Format texte Prometheus, urllib seul
(aucune dépendance ajoutée à l'image Airflow).

Règle d'or : l'observabilité ne doit jamais casser le pipeline. Sans PUSHGATEWAY_URL (CI, local) ou si le
Pushgateway est injoignable, on log un avertissement et on continue.
"""
from __future__ import annotations

import os
import re
import urllib.request

# métrique -> valeur, ou métrique -> liste de (labels, valeur)
Metrics = dict[str, float | list[tuple[dict[str, str], float]]]

_NAME = re.compile(r"^[a-zA-Z_:][a-zA-Z0-9_:]*$")


def _labels(labels: dict[str, str]) -> str:
    if not labels:
        return ""
    esc = {k: str(v).replace("\\", "\\\\").replace('"', '\\"').replace("\n", " ") for k, v in labels.items()}
    return "{" + ",".join(f'{k}="{v}"' for k, v in sorted(esc.items())) + "}"


def render(metrics: Metrics, help_text: dict[str, str] | None = None) -> str:
    """Rend les métriques au format d'exposition texte Prometheus (type gauge)."""
    lines = []
    for name, value in metrics.items():
        if not _NAME.match(name):
            raise ValueError(f"nom de métrique invalide : {name}")
        if help_text and name in help_text:
            lines.append(f"# HELP {name} {help_text[name]}")
        lines.append(f"# TYPE {name} gauge")
        series = value if isinstance(value, list) else [({}, value)]
        for labels, v in series:
            lines.append(f"{name}{_labels(labels)} {float(v)}")
    return "\n".join(lines) + "\n"


def push(job: str, metrics: Metrics, grouping: dict[str, str] | None = None,
         help_text: dict[str, str] | None = None, url: str | None = None, timeout: float = 5.0) -> bool:
    """PUT : remplace le groupe (job + grouping) dans le Pushgateway. Retourne True si publié."""
    url = url or os.getenv("PUSHGATEWAY_URL")
    if not url:
        return False
    path = f"/metrics/job/{job}" + "".join(f"/{k}/{v}" for k, v in (grouping or {}).items())
    req = urllib.request.Request(url.rstrip("/") + path, data=render(metrics, help_text).encode(), method="PUT",
                                 headers={"Content-Type": "text/plain; version=0.0.4"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return 200 <= resp.status < 300
    except Exception as exc:  # jamais bloquant
        print(f"[metrics] Pushgateway injoignable ({exc.__class__.__name__}: {exc}) : métriques non publiées")
        return False
