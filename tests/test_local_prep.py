"""Unit tests for local preparation helpers (no source data, no network)."""
import io
import json

import pytest
from bson import BSON

import glamira_cloud_ready as cloud
import glamira_money_patch as money
import glamira_profile as profile


def test_iter_bson_reads_length_prefixed_documents():
    raw = BSON.encode({"collection": "view_home_page"}) + BSON.encode({"collection": "checkout"})
    docs = list(profile.iter_bson(io.BytesIO(raw)))
    assert [d["collection"] for d in docs] == ["view_home_page", "checkout"]


def test_iter_bson_rejects_truncated_document():
    raw = BSON.encode({"collection": "checkout"})[:-2]
    with pytest.raises(ValueError, match="Truncated"):
        list(profile.iter_bson(io.BytesIO(raw)))


@pytest.mark.parametrize("value, expected_status", [
    ("8.8.8.8", "public_ip"),
    ("10.0.0.1", "non_public_ip"),
    ("::ffff:8.8.8.8", "public_ip"),          # IPv4-mapped IPv6 is normalized
    ("fe80::1%eth0", "invalid_ip"),           # scope IDs are rejected
    ("1.2.3.4, 5.6.7.8", "invalid_ip"),       # no X-Forwarded-For chains
    ("", "blank_string"),
    (None, "explicit_null"),
    (123, "invalid_type"),
])
def test_classify_ip(value, expected_status):
    status, _ = profile.classify_ip(value)
    assert status == expected_status


def test_classify_ip_missing_field():
    assert profile.classify_ip(profile.MISSING) == ("missing_field", None)


@pytest.mark.parametrize("token, expected", [
    ("€", "€"), ("CAD $", "CAD $"), ("лв.", "лв."),
    ("12 EUR", None),                 # digits are not a currency token
    ("x" * 17, None),                 # length bound
    (None, None),
])
def test_currency_token(token, expected):
    assert money.currency_token(token) == expected


@pytest.mark.parametrize("text, expected", [
    ("1.234,56", "1.234,56"),         # preserved verbatim; no decimal guessing
    ("1&nbsp;234,56", "1 234,56"),     # HTML entity normalized
    ("please call me at home", None),  # free text rejected
    ("abc", None),                     # no digits
])
def test_price_text(text, expected):
    assert money.price_text(text) == expected


def test_clean_options_keeps_only_identifiers():
    from collections import Counter
    issues = Counter()
    result = cloud.clean_options(
        [{"option_id": "12", "value_id": "34", "option_label": "Free text"},
         {"option_id": "bad id!"}], issues, "cart_option")
    assert json.loads(result) == [{"option_id": "12", "value_id": "34", "quality": None}]
    assert issues["cart_option_option_id_rejected"] == 1
