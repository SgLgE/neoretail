"""Pseudonymisation RGPD : HMAC-SHA256 salé (déterministe -> jointures possibles, non réversible)."""
from __future__ import annotations

import hashlib
import hmac

import pandas as pd

from neoretail.config import settings


def pseudonymize_value(value: object, salt: str | None = None) -> str | None:
    # None, NaN et pd.NA (colonnes "string" pandas) restent nuls : ne jamais hasher le texte "<NA>"
    if value is None or value is pd.NA or (isinstance(value, float) and pd.isna(value)):
        return None
    key = (salt or settings.pseudo_salt).encode()
    normalized = str(value).strip().lower().encode()
    return hmac.new(key, normalized, hashlib.sha256).hexdigest()


def pseudonymize_columns(df: pd.DataFrame, columns: list[str], drop_original: bool = True) -> pd.DataFrame:
    """Remplace chaque colonne sensible `col` par `col_hash`. Minimisation : l'originale est supprimée."""
    out = df.copy()
    for col in columns:
        if col in out.columns:
            out[f"{col}_hash"] = out[col].map(pseudonymize_value)
            if drop_original:
                out = out.drop(columns=[col])
    return out
