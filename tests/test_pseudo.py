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


def test_original_pii_column_is_dropped():
    df = pd.DataFrame({"email": ["a@b.c"], "city": ["Lyon"]})
    out = pseudonymize_columns(df, ["email"])
    assert "email" not in out.columns and "email_hash" in out.columns
