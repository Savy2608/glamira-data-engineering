#!/usr/bin/env python3
"""Glamira Project 5: Bronze -> Silver -> Gold, Dataproc Serverless Spark 3.5.
No raw identifiers, no overwrite, no FX/revenue assumptions. All timestamps UTC.
Run with --base gs://BUCKET --run-id v1. New run-id for every retry.
"""
import argparse
import json
import re

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DecimalType

EXPECTED = {
    "events": 41_432_473, "ip_geo": 3_239_627, "cart_items": 822_438,
    "event_money": 187_901, "cart_money": 35_065,
    "checkout_success_events": 26_079,
}
# Explicit ISO codes and locally recognizable, unambiguous tokens in this dump.
ISO = """EUR USD GBP CHF AUD CAD NZD SGD HKD MXN COP CLP CZK HUF PLN TRY
BGN HRK PHP VND INR RON AED ZAR AZN MYR TWD SEK NOK DKK ISK KWD IDR
AFN GTQ CRC UYU DOP PYG BOB BRL HNL UAH THB KRW JPY CNY""".split()
CURRENCY = {code: code for code in ISO}
CURRENCY.update({
    "€": "EUR", "AU $": "AUD", "CAD $": "CAD", "$ CAD": "CAD",
    "MXN $": "MXN", "SGD $": "SGD", "NZD $": "NZD", "COP $": "COP",
    "HKD $": "HKD", "USD $": "USD", "US $": "USD", "KČ": "CZK",
    "FT": "HUF", "ZŁ": "PLN", "₺": "TRY", "ЛВ": "BGN",
    "ЛВ.": "BGN", "KN": "HRK", "₱": "PHP", "₫": "VND",
    "R$": "BRL", "₹": "INR", "GTQ Q": "GTQ", "CRC ₡": "CRC",
    "DOP $": "DOP", "NT$": "TWD", "RM": "MYR", "HNL L": "HNL",
    "BOB BS": "BOB", "₴": "UAH", "₲": "PYG", "RP": "IDR", "฿": "THB",
})
AMBIGUOUS = ["$", "KR", "¥", "£", "₩", "DIN.", "DIN", "LEI"]


def normalize_money(df):
    """Only parse recognized locale formats; preserve rejected input as text."""
    p = F.trim(F.regexp_replace(F.col("price_text"), "[\u00a0\u202f]", " "))
    # A single separator with three trailing digits could mean decimal or thousands.
    integer = p.rlike(r"^[+-]?[0-9]+$")
    decimal = p.rlike(r"^[+-]?[0-9]+[.,][0-9]{1,2}$")
    eu = p.rlike(r"^[+-]?[0-9]{1,3}(\.[0-9]{3})+,[0-9]{1,2}$")
    us = p.rlike(r"^[+-]?[0-9]{1,3}(,[0-9]{3})+\.[0-9]{1,2}$")
    space_group = p.rlike(r"^[+-]?[0-9]{1,3}( [0-9]{3})+([.,][0-9]{1,2})?$")
    apostrophe = p.rlike(r"^[+-]?[0-9]{1,3}('[0-9]{3})+([.,][0-9]{1,2})?$")
    canonical = (
        F.when(integer, p)
         .when(decimal, F.regexp_replace(p, ",", "."))
         .when(eu, F.regexp_replace(F.regexp_replace(p, r"\.", ""), ",", "."))
         .when(us, F.regexp_replace(p, ",", ""))
         .when(space_group | apostrophe,
               F.regexp_replace(F.regexp_replace(p, "[ ']", ""), ",", "."))
    )
    # Limit digits before casting, even under Spark ANSI mode.
    safe = F.when(canonical.rlike(r"^[+-]?[0-9]{1,18}(\.[0-9]{1,2})?$"), canonical)
    token = F.upper(F.trim(F.col("currency_token")))
    lookup = F.create_map(*[F.lit(x) for pair in CURRENCY.items() for x in pair])
    return (
        df.withColumn("listed_price_amount", safe.cast(DecimalType(20, 2)))
          .withColumn("price_parse_status",
                      F.when(p.isNull() | (p == ""), "missing")
                       .when(F.col("listed_price_amount").isNotNull(), "parsed")
                       .when(p.rlike(r"^[+-]?[0-9]+[.,][0-9]{3}$"), "ambiguous_separator")
                       .otherwise("unsupported_format"))
          .withColumn("currency_code", F.element_at(lookup, token))
          .withColumn("currency_mapping_status",
                      F.when(token.isNull() | (token == ""), "missing")
                       .when(F.col("currency_code").isNotNull(), "mapped")
                       .when(token.isin(AMBIGUOUS), "ambiguous")
                       .otherwise("unknown"))
    )


def assert_count(df, expected, label):
    n = df.count()
    print(f"CHECK {label}: {n:,} expected {expected:,}", flush=True)
    if n != expected:
        raise RuntimeError(f"{label}: row count mismatch: {n} != {expected}")
    return n


def assert_unique(df, keys, label):
    condition = F.col(keys[0]).isNull()
    for k in keys[1:]:
        condition = condition | F.col(k).isNull()
    if df.where(condition).limit(1).count():
        raise RuntimeError(f"{label}: null join key in {keys}")
    if df.groupBy(*keys).count().where(F.col("count") > 1).limit(1).count():
        raise RuntimeError(f"{label}: duplicate join key in {keys}")


def assert_empty(df, label):
    if df.limit(1).count():
        raise RuntimeError(f"{label}: unexpected rows")


def save(df, path, partition=None):
    print(f"WRITE {path}", flush=True)
    writer = df.write.mode("errorifexists").option("compression", "snappy")
    if partition:
        writer = writer.partitionBy(partition)
    writer.parquet(path)


def build(spark, base, run_id, expected=EXPECTED, partitions=96):
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.shuffle.partitions", str(partitions))
    spark.conf.set("spark.sql.parquet.mergeSchema", "false")
    bronze = f"{base}/bronze"
    silver = f"{base}/silver/{run_id}"
    gold = f"{base}/gold/{run_id}"
    # Fail before writing anything if either run prefix is already present.
    jvm = spark._jvm
    for output in (silver, gold):
        p = jvm.org.apache.hadoop.fs.Path(output)
        if p.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()).exists(p):
            raise RuntimeError(f"Run prefix already exists: {output}; use a new --run-id.")

    tables = {k: spark.read.parquet(f"{bronze}/{k}/*.parquet")
              for k in ("events", "ip_geo", "cart_items", "event_money", "cart_money")}
    for k, df in tables.items():
        print(f"SCHEMA {k}: {df.schema.simpleString()}", flush=True)
        assert_count(df, expected[k], "bronze/" + k)
    events, geo, cart, em, cm = (tables[k] for k in
                                 ("events", "ip_geo", "cart_items", "event_money", "cart_money"))
    # Geo and money tables must be many-to-one, not multiply the event rows.
    assert_unique(geo, ["ip_key"], "geo")
    assert_unique(em, ["event_id"], "event_money")
    assert_unique(cm, ["event_id", "line_number"], "cart_money")
    assert_unique(cart, ["event_id", "line_number"], "cart_items")
    checkout = events.where(F.col("event_type") == "checkout_success")
    add_to_cart = events.where(F.col("event_type") == "add_to_cart_action")
    assert_count(checkout, expected["checkout_success_events"], "checkout_success events")
    assert_unique(checkout, ["event_id"], "checkout_success events")
    assert_unique(add_to_cart, ["event_id"], "add_to_cart events")
    assert_empty(em.join(add_to_cart.select("event_id"), "event_id", "left_anti"),
                 "orphan event_money")
    checkout_cart = cart.where(F.col("event_type") == "checkout_success")
    assert_count(checkout_cart, expected["cart_money"], "checkout_success cart lines")
    assert_empty(cm.join(checkout_cart.select("event_id", "line_number"),
                         ["event_id", "line_number"], "left_anti"), "orphan cart_money")
    assert_empty(checkout_cart.join(checkout.select("event_id"), "event_id", "left_anti"),
                 "orphan checkout line")

    geo_fields = ["ip_key", "ip_version", "geo_status", "country_code",
                  "country_name", "region", "city"]
    event_enriched = (
        events.join(geo.select(*geo_fields), "ip_key", "left")
              .join(F.broadcast(em.select("event_id", "currency_token", "price_text")
                                .withColumn("money_patch_present", F.lit(True))), "event_id", "left")
              .withColumn("geo_status", F.coalesce("geo_status",
                   F.when(F.col("ip_key").isNull(),
                          F.coalesce(F.col("ip_input_status"), F.lit("missing_ip")))
                    .otherwise(F.lit("missing_geo_mapping"))))
              .withColumn("event_ts", F.timestamp_seconds(F.col("time_stamp")))
              .withColumn("event_date", F.to_date("event_ts"))
    )
    event_enriched = normalize_money(event_enriched).withColumn(
        "money_patch_present", F.coalesce("money_patch_present", F.lit(False)))
    save(event_enriched.repartition(partitions, "event_date"), f"{silver}/events", "event_date")
    se = spark.read.parquet(f"{silver}/events")
    assert_count(se, expected["events"], "silver/events")
    assert_count(se.where("money_patch_present"), expected["event_money"], "event patch joins")
    assert_empty(se.where(F.col("event_date").isNull()), "null event dates")

    cart_enriched = normalize_money(
        cart.join(F.broadcast(cm.select("event_id", "line_number", "currency_token", "price_text")
                              .withColumn("money_patch_present", F.lit(True))),
                  ["event_id", "line_number"], "left")
    ).withColumn("money_patch_present", F.coalesce("money_patch_present", F.lit(False)))
    save(cart_enriched, f"{silver}/cart_items")
    sc = spark.read.parquet(f"{silver}/cart_items")
    assert_count(sc, expected["cart_items"], "silver/cart_items")
    assert_count(sc.where("money_patch_present"), expected["cart_money"], "cart patch joins")
    # Preserve one line per successful checkout event+line, NOT a verified invoice.
    context = se.where(F.col("event_type") == "checkout_success").select(
        "event_id", "event_ts", "event_date", "store_id", "device_type",
        "country_code", "country_name", "region", "city", "geo_status",
        F.col("order_key").alias("event_order_key"))
    sales = (
        sc.where(F.col("event_type") == "checkout_success")
          .join(context, "event_id", "inner")
          .withColumn("order_key", F.coalesce("order_key", "event_order_key"))
          .drop("event_order_key")
          .withColumnRenamed("amount", "quantity_raw")
          .select("event_id", "line_number", "order_key", "event_ts", "event_date",
                  "store_id", "product_id", "quantity_raw", "device_type", "country_code",
                  "country_name", "region", "city", "geo_status", "price_text", "currency_token",
                  "listed_price_amount", "currency_code", "price_parse_status",
                  "currency_mapping_status", "option_ids_json")
    )
    save(sales, f"{gold}/fact_sales")
    sf = spark.read.parquet(f"{gold}/fact_sales").cache()
    assert_count(sf, expected["cart_money"], "gold/fact_sales")
    assert_unique(sf, ["event_id", "line_number"], "gold/fact_sales")
    save(se.groupBy("event_date", "event_type", "store_id", "country_code")
           .agg(F.count("*").alias("event_count")), f"{gold}/daily_events")
    daily = spark.read.parquet(f"{gold}/daily_events")
    daily_total = daily.agg(F.sum("event_count")).first()[0]
    if daily_total != expected["events"]:
        raise RuntimeError(f"Daily event reconciliation failed: {daily_total}")

    # Natural business keys; the source contains no product/store master descriptions.
    dates = se.select("event_date").distinct().withColumn("year", F.year("event_date")) \
        .withColumn("month", F.month("event_date")).withColumn("day", F.dayofmonth("event_date")) \
        .withColumn("day_of_week", F.dayofweek("event_date"))
    save(dates, f"{gold}/dim_date")
    save(se.select("store_id").where("store_id IS NOT NULL").distinct(), f"{gold}/dim_store")
    product_ids = se.select("product_id").unionByName(sc.select("product_id"))
    save(product_ids.where("product_id IS NOT NULL").distinct(), f"{gold}/dim_product")
    save(se.select("event_type").where("event_type IS NOT NULL").distinct(), f"{gold}/dim_event_type")
    # Country only: unique country_code; keep region/city in fact, do not invent country master attributes.
    save(se.select("country_code").where("country_code IS NOT NULL").distinct(),
         f"{gold}/dim_country")

    def grouped(df, field):
        return {str(r[field]): r["count"] for r in df.groupBy(field).count().collect()}

    span = se.agg(F.min("event_date").alias("min"), F.max("event_date").alias("max")).first()
    report = {
        "run_id": run_id, "complete": True, "bronze_expected_rows": expected,
        "silver_events": expected["events"], "silver_cart_items": expected["cart_items"],
        "gold_sales_lines": expected["cart_money"], "daily_event_total": daily_total,
        "event_date_min_utc": str(span["min"]), "event_date_max_utc": str(span["max"]),
        "geo_status_by_event": grouped(se, "geo_status"),
        "sales_price_parse_status": grouped(sf, "price_parse_status"),
        "sales_currency_mapping_status": grouped(sf, "currency_mapping_status"),
        "successful_checkout_events": expected["checkout_success_events"],
        "sales_lines_missing_order_key": sf.where("order_key IS NULL").count(),
        "sales_lines_nonpositive_or_missing_quantity": sf.where(
            "quantity_raw IS NULL OR quantity_raw <= 0").count(),
        "money_note": "Listed price only: no FX conversion, no inferred currency from IP, "
                      "no verified order revenue or unit-price semantics.",
    }
    # One JSON record; written last so existence signals completed reconciliation.
    report_json = json.dumps(report, ensure_ascii=False, sort_keys=True)
    spark.createDataFrame([(report_json,)], ["value"]).coalesce(1).write.mode(
        "errorifexists").text(f"{gold}/quality_report")
    print("GLAMIRA_ETL_COMPLETE " + report_json, flush=True)
    sf.unpersist()
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", required=True)
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args()
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,50}", args.run_id):
        parser.error("--run-id must be 1-50 letters/digits/_/-")
    spark = SparkSession.builder.appName("GlamiraProject5-BronzeSilverGold").getOrCreate()
    try:
        build(spark, args.base.rstrip("/"), args.run_id)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
