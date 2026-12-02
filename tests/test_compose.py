"""Garde-fou de reproductibilité : aucune image Docker externe ne flotte sur `latest`.

Risque n°1 du post-mortem : une image qui change ou disparaît casse la plateforme.
"""
from __future__ import annotations

from pathlib import Path

import yaml

COMPOSE = Path(__file__).resolve().parents[1] / "docker-compose.yml"


def _images() -> dict[str, str]:
    services = yaml.safe_load(COMPOSE.read_text())["services"]
    return {name: svc["image"] for name, svc in services.items() if "image" in svc}


def test_images_externes_epinglees():
    flottantes = []
    for service, image in _images().items():
        if image.startswith("neoretail/"):  # images construites par le dépôt (section build)
            continue
        ref = image.split("@")[0]
        tag = ref.rsplit(":", 1)[1] if ":" in ref.rsplit("/", 1)[-1] else "latest"
        if tag == "latest" and "@sha256:" not in image:
            flottantes.append(f"{service}: {image}")
    assert not flottantes, f"images non épinglées (version ou digest requis) : {flottantes}"


def test_minio_et_aws_cli_par_digest():
    images = _images()
    for service in ("minio", "minio-init"):
        assert "@sha256:" in images[service], f"{service} doit être épinglé par digest : {images[service]}"
