import pytest

from src.privacy import MissingSaltError, get_salt, hash_columns, hash_value, redact_text

SALT = "test-salt-0123456789abcdef"


def test_hash_is_deterministic_and_case_insensitive():
    assert hash_value("Ava.Chen@alpha-brands.example ", SALT) == hash_value("ava.chen@alpha-brands.example", SALT)
    assert len(hash_value("x@y.example", SALT)) == 64


def test_salt_changes_the_hash():
    assert hash_value("x@y.example", SALT) != hash_value("x@y.example", SALT + "2")


def test_hash_columns_removes_raw_value():
    out = hash_columns({"campaign_id": "cmp_101", "owner_email": "x@y.example"}, ["owner_email"], SALT)
    assert "owner_email" not in out
    assert out["owner_email_sha256"] == hash_value("x@y.example", SALT)
    assert "x@y.example" not in str(out)


def test_null_stays_null():
    assert hash_value(None, SALT) is None


def test_refuses_to_hash_without_salt(monkeypatch):
    with pytest.raises(MissingSaltError):
        hash_value("x@y.example", "")
    monkeypatch.setenv("PII_HASH_SALT", "short")
    with pytest.raises(MissingSaltError):
        get_salt()


def test_redacts_emails_in_text():
    text, counts = redact_text("Client contact for approvals: maya.patel@gamma-health.example\nThanks")
    assert "@" not in text and "[REDACTED_EMAIL]" in text
    assert counts == {"EMBEDDED_EMAIL": 1}
