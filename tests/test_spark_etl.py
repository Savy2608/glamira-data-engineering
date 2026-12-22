"""Local Spark tests for the Bronze -> Silver -> Gold job.

Runs on a tiny hand-written fixture in a temp directory. Never touches GCS or BigQuery.
"""
from decimal import Decimal

import pytest

from pyspark.sql import SparkSession

import glamira_spark_etl as etl


@pytest.fixture(scope="module")
def spark():
    session = (SparkSession.builder.master("local[1]").appName("glamira-tests")
               .config("spark.ui.enabled", "false").getOrCreate())
    yield session
    session.stop()


@pytest.mark.parametrize("price, token, amount, price_status, currency, currency_status", [
    ("1.234,56", "€", Decimal("1234.56"), "parsed", "EUR", "mapped"),
    ("1,234.56", "CAD $", Decimal("1234.56"), "parsed", "CAD", "mapped"),
    ("1 234,5", "zł", Decimal("1234.50"), "parsed", "PLN", "mapped"),
    ("1'234.50", "CHF", Decimal("1234.50"), "parsed", "CHF", "mapped"),
    ("1.234", "$", None, "ambiguous_separator", None, "ambiguous"),
    ("", None, None, "missing", None, "missing"),
])
def test_normalize_money(spark, price, token, amount, price_status, currency, currency_status):
    df = spark.createDataFrame([(price, token)], "price_text string, currency_token string")
    row = etl.normalize_money(df).first()
    assert row.listed_price_amount == amount
    assert row.price_parse_status == price_status
    assert row.currency_code == currency
    assert row.currency_mapping_status == currency_status


def _write_bronze(spark, base):
    e = "event_id string, event_type string, time_stamp long, ip_key string, ip_input_status string, " \
        "store_id string, product_id string, device_type string, order_key string"
    events = [
        ("e1", "view_product_detail", 1585699200, "ipA", "public_ip", "6", "p1", "desktop", None),
        ("e2", "add_to_cart_action", 1585699300, "ipA", "public_ip", "6", "p1", "desktop", None),
        ("e3", "checkout_success", 1585785600, "ipB", "public_ip", "6", None, "mobile", "o1"),
        ("e4", "view_home_page", 1585785700, None, "missing_field", "6", None, "mobile", None),
    ]
    geo = [("ipA", 4, "matched", "DE", "Germany", "Berlin", "Berlin"),
           ("ipB", 4, "partial_match", "FR", "France", "", "")]
    cart = [("e3", "checkout_success", "o1", 1, "p1", 2, None, None, "[]"),
            ("e3", "checkout_success", "o1", 2, "p2", 1, None, None, "[]")]
    em = [("e2", "€", "1.234,56")]
    cm = [("e3", 1, "€", "99,90"), ("e3", 2, "$", "10.00")]
    frames = {
        "events": spark.createDataFrame(events, e),
        "ip_geo": spark.createDataFrame(geo, "ip_key string, ip_version int, geo_status string, "
                                        "country_code string, country_name string, region string, city string"),
        "cart_items": spark.createDataFrame(cart, "event_id string, event_type string, order_key string, "
                                            "line_number long, product_id string, amount long, currency string, "
                                            "price_raw string, option_ids_json string"),
        "event_money": spark.createDataFrame(em, "event_id string, currency_token string, price_text string"),
        "cart_money": spark.createDataFrame(cm, "event_id string, line_number long, "
                                            "currency_token string, price_text string"),
    }
    for name, df in frames.items():
        df.coalesce(1).write.parquet(f"{base}/bronze/{name}")
    return {"events": 4, "ip_geo": 2, "cart_items": 2, "event_money": 1,
            "cart_money": 2, "checkout_success_events": 1}


def test_build_end_to_end_and_refuses_rerun(spark, tmp_path):
    base = f"file://{tmp_path}"
    expected = _write_bronze(spark, base)
    report = etl.build(spark, base, "t1", expected=expected, partitions=2)

    assert report["daily_event_total"] == 4
    assert report["gold_sales_lines"] == 2
    assert report["sales_lines_missing_order_key"] == 0
    assert report["sales_currency_mapping_status"] == {"mapped": 1, "ambiguous": 1}
    assert report["geo_status_by_event"]["missing_field"] == 1   # unmatched rows are kept

    sales = spark.read.parquet(f"{base}/gold/t1/fact_sales")
    assert sales.count() == 2 and sales.select("order_key").distinct().count() == 1
    assert {r.country_code for r in sales.collect()} == {"FR"}
    for table in ("daily_events", "dim_date", "dim_product", "dim_store",
                  "dim_country", "dim_event_type", "quality_report"):
        assert spark.read.parquet(f"{base}/gold/t1/{table}").count() > 0 if table != "quality_report" \
            else spark.read.text(f"{base}/gold/t1/{table}").count() == 1

    # A completed run prefix must never be overwritten.
    with pytest.raises(RuntimeError, match="already exists"):
        etl.build(spark, base, "t1", expected=expected, partitions=2)


def test_build_fails_fast_on_row_count_mismatch(spark, tmp_path):
    base = f"file://{tmp_path}"
    expected = _write_bronze(spark, base)
    expected["events"] = 999
    with pytest.raises(RuntimeError, match="row count mismatch"):
        etl.build(spark, base, "t2", expected=expected, partitions=2)


@pytest.mark.parametrize("rows, error", [
    ([("key",), ("key",)], "duplicate join key"),
    ([(None,)], "null join key"),
])
def test_assert_unique_rejects_unsafe_keys(spark, rows, error):
    df = spark.createDataFrame(rows, "join_key string")
    with pytest.raises(RuntimeError, match=error):
        etl.assert_unique(df, ["join_key"], "fixture")


def test_assert_empty_rejects_orphan_rows(spark):
    df = spark.createDataFrame([("orphan",)], "join_key string")
    with pytest.raises(RuntimeError, match="unexpected rows"):
        etl.assert_empty(df, "orphan fixture")
