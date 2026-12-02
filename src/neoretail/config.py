"""Configuration centralisée, pilotée par variables d'environnement (dev/stage/prod)."""
from __future__ import annotations

import os
from dataclasses import dataclass, field


def _env(name: str, default: str) -> str:
    return os.getenv(name, default)


@dataclass(frozen=True)
class Settings:
    env: str = field(default_factory=lambda: _env("NEORETAIL_ENV", "dev"))
    # Racine du lakehouse : "s3://lakehouse" (MinIO) en Docker, ou un chemin local
    lake_root: str = field(default_factory=lambda: _env("LAKE_ROOT", "./.lake"))
    # Pack de données fourni (décompressé, hors Git) : raw/, stream/, cdc/, metadata/
    pack_dir: str = field(default_factory=lambda: _env("PACK_DIR", "./data/pack/neoretail_bigdata_pack"))
    # Date de snapshot des référentiels lors du chargement historique (fin de période du pack)
    pack_end_date: str = field(default_factory=lambda: _env("PACK_END_DATE", "2026-08-31"))

    s3_endpoint: str = field(default_factory=lambda: _env("S3_ENDPOINT", "http://minio:9000"))
    s3_access_key: str = field(default_factory=lambda: _env("MINIO_ROOT_USER", "minio"))
    s3_secret_key: str = field(default_factory=lambda: _env("MINIO_ROOT_PASSWORD", "minio123"))
    s3_region: str = field(default_factory=lambda: _env("S3_REGION", "us-east-1"))

    kafka_bootstrap: str = field(default_factory=lambda: _env("KAFKA_BOOTSTRAP", "redpanda:9092"))
    clickstream_topic: str = field(default_factory=lambda: _env("CLICKSTREAM_TOPIC", "clickstream.events.v1"))

    # Sel utilisé pour la pseudonymisation (RGPD) — NE JAMAIS committer la vraie valeur
    pseudo_salt: str = field(default_factory=lambda: _env("PSEUDO_SALT", "change-me"))

    @property
    def is_s3(self) -> bool:
        return self.lake_root.startswith("s3://")

    @property
    def storage_options(self) -> dict[str, str] | None:
        if not self.is_s3:
            return None
        return {
            "AWS_ENDPOINT_URL": self.s3_endpoint,
            "AWS_ACCESS_KEY_ID": self.s3_access_key,
            "AWS_SECRET_ACCESS_KEY": self.s3_secret_key,
            "AWS_REGION": self.s3_region,
            "AWS_ALLOW_HTTP": "true",
            "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
        }

    def table_uri(self, zone: str, table: str) -> str:
        """Ex: table_uri('bronze', 'pos_sales') -> s3://lakehouse/bronze/pos_sales"""
        return f"{self.lake_root.rstrip('/')}/{zone}/{table}"


settings = Settings()
