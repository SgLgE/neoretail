import pandas as pd

from neoretail.pseudo import pseudonymize_columns, pseudonymize_value


def test_pseudonymize_is_deterministic_and_normalized():
    a = pseudonymize_value("Alice@Example.com ", salt="s")
    b = pseudonymize_value("alice@example.com", salt="s")
    assert a == b and len(a) == 64


def test_salt_changes_hash():
    assert pseudonymize_value("x", salt="s1") != pseudonymize_value("x", salt="s2")


def test_null_stays_null():
    assert pseudonymize_value(None) is None
    assert pseudonymize_value(pd.NA) is None
    assert pseudonymize_value(float("nan")) is None


def test_missing_values_in_string_column_stay_null():
    df = pd.DataFrame({"customer_id": ["C1", None]}, dtype="string")
    out = pseudonymize_columns(df, ["customer_id"])
    assert out["customer_id_hash"].isna().tolist() == [False, True]


def test_original_pii_column_is_dropped():
    df = pd.DataFrame({"email": ["a@b.c"], "city": ["Lyon"]})
    out = pseudonymize_columns(df, ["email"])
    assert "email" not in out.columns and "email_hash" in out.columns
