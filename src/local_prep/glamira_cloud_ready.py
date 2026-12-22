#!/usr/bin/env python3
"""Create a minimized, pseudonymized Bronze staging copy from Glamira Parquet.
Local only. No network access or upload. Keep the source and HMAC key local.
"""
import argparse
import functools
import hashlib
import hmac
import json
import os
import re
import shutil
import time
from collections import Counter
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

HOME = Path.home() / "Downloads"
ID_RE = r"^[A-Za-z0-9_-]{1,80}$"
PRICE_RE = r"^[+-]?[0-9][0-9., ]{0,30}$"
KEY_RE = r"^[a-f0-9]{64}$"
CURRENCY_RE = r"^[A-Z]{3}$"

PASSTHROUGH = [
    "event_type", "time_stamp", "has_email", "has_search_term",
    "recommendation", "recommendation_clicked_position",
    "recommendation_product_position", "utm_source_flag", "utm_medium_flag",
    "ip_input_status", "is_paypal",
]
ID_FIELDS = ["store_id", "product_id", "viewing_product_id", "cat_id",
             "collect_id", "recommendation_product_id"]
KEY_FIELDS = ["device_key", "user_key", "ip_key"]
SOURCE_COLS = PASSTHROUGH + ID_FIELDS + KEY_FIELDS + [
    "event_id", "api_version", "order_id", "price_raw", "currency",
    "option_json", "cart_products_json", "user_agent", "utm_source", "utm_medium",
]
GEO_COLUMNS = {"ip_key", "ip_version", "geo_status", "country_code",
               "country_name", "region", "city", "source_event_count"}
ITEM_SCHEMA = pa.schema([
    ("event_id", pa.string()), ("event_type", pa.string()), ("order_key", pa.string()),
    ("line_number", pa.int64()), ("product_id", pa.string()), ("amount", pa.int64()),
    ("currency", pa.string()), ("price_raw", pa.string()), ("option_ids_json", pa.string()),
])

def approved(v, pattern=ID_RE):
    if isinstance(v, bool):
        return None
    if isinstance(v, int):
        v = str(v)
    if not isinstance(v, str):
        return None
    v = v.strip()
    return v if re.fullmatch(pattern, v) else None

def clean_arr(arr, pattern, issues, name, uppercase=False):
    arr = pc.utf8_trim_whitespace(arr)
    if uppercase:
        arr = pc.utf8_upper(arr)
    valid = pc.match_substring_regex(arr, pattern)
    bad = pc.and_(pc.is_valid(arr), pc.invert(pc.fill_null(valid, False)))
    n = pc.sum(pc.cast(bad, pa.int64())).as_py() or 0
    if n:
        issues[name + "_rejected"] += n
    return pc.if_else(valid, arr, pa.scalar(None, pa.string()))

def clean_options(value, issues, context):
    if not isinstance(value, list):
        if value is not None:
            issues[context + "_not_list"] += 1
        return None
    result = []
    for choice in value:
        if not isinstance(choice, dict):
            issues[context + "_invalid_item"] += 1
            continue
        item = {k: approved(choice.get(k)) for k in ("option_id", "value_id", "quality")}
        for k, v in item.items():
            raw = choice.get(k)
            if raw is not None and raw != "" and v is None:
                issues[context + "_" + k + "_rejected"] += 1
        if any(v is not None for v in item.values()):
            result.append(item)
    return json.dumps(result, separators=(",", ":"))

def device_type(user_agent):
    ua = pc.utf8_lower(pc.fill_null(user_agent, ""))
    def match(p):
        return pc.match_substring_regex(ua, p)
    # Coarse heuristic only; raw UA is not exported.
    return pc.if_else(match("ipad|tablet|kindle"),
        pa.scalar("tablet"), pc.if_else(match("mobile|iphone|android|ipod"),
        pa.scalar("mobile"), pc.if_else(match("windows|macintosh|linux|cros"),
        pa.scalar("desktop"), pa.scalar("unknown"))))

def transform_batch(batch, order_key, issues):
    c = {name: batch.column(name) for name in batch.schema.names}
    out = {name: c[name] for name in PASSTHROUGH}
    out["event_id"] = clean_arr(c["event_id"], r"^[a-fA-F0-9]{24}$", issues, "event_id")
    if out["event_id"].null_count:
        raise ValueError("Missing/invalid event_id; refusing to lose join keys.")
    for name in ID_FIELDS:
        out[name] = clean_arr(c[name], ID_RE, issues, name)
    for name in KEY_FIELDS:
        out[name] = clean_arr(c[name], KEY_RE, issues, name)
        if out[name].null_count != c[name].null_count:
            raise ValueError(f"Non-HMAC value in {name}; check source.")
    out["api_version"] = clean_arr(c["api_version"], r"^[A-Za-z0-9._-]{1,32}$", issues, "api_version")
    out["currency"] = clean_arr(c["currency"], CURRENCY_RE, issues, "currency", uppercase=True)
    out["price_raw"] = clean_arr(c["price_raw"], PRICE_RE, issues, "price")
    orders = [order_key(v) for v in c["order_id"].to_pylist()]
    out["order_key"] = pa.array(orders, type=pa.string())
    out["device_type"] = device_type(c["user_agent"])
    out["has_utm_source_text"] = pc.is_valid(c["utm_source"])
    out["has_utm_medium_text"] = pc.is_valid(c["utm_medium"])

    # Preserve product-option identifiers, never free-text labels or arbitrary dictionary values.
    kinds, safe_options = [], []
    for raw in c["option_json"].to_pylist():
        if raw is None:
            kinds.append(None); safe_options.append(None)
        elif raw.lstrip().startswith("{"):
            kinds.append("dict"); safe_options.append(None)
            issues["listing_filter_payload_omitted"] += 1
        else:
            try:
                obj = json.loads(raw)
            except (ValueError, TypeError, RecursionError):
                kinds.append("invalid"); safe_options.append(None)
                issues["option_json_parse_error"] += 1
                continue
            kinds.append("list" if isinstance(obj, list) else "other")
            safe_options.append(clean_options(obj, issues, "top_option"))
    out["option_kind"] = pa.array(kinds, type=pa.string())
    out["option_ids_json"] = pa.array(safe_options, type=pa.string())

    # Flatten cart product rows now; Spark later builds canonical sales facts.
    items = []
    cart_payloads = c["cart_products_json"].to_pylist()
    event_ids = out["event_id"].to_pylist()
    event_types = c["event_type"].to_pylist()
    for i, raw in enumerate(cart_payloads):
        if raw is None:
            continue
        issues["cart_events_with_payload"] += 1
        try:
            cart = json.loads(raw)
        except (ValueError, TypeError, RecursionError):
            issues["cart_json_parse_error"] += 1
            continue
        if not isinstance(cart, list):
            issues["cart_not_list"] += 1
            continue
        for j, item in enumerate(cart, 1):
            if not isinstance(item, dict):
                issues["cart_invalid_item"] += 1
                continue
            amount = item.get("amount")
            if isinstance(amount, bool) or not isinstance(amount, int) or not -(2**63) <= amount < 2**63:
                if amount is not None:
                    issues["cart_amount_rejected"] += 1
                amount = None
            product_id = approved(item.get("product_id"))
            if item.get("product_id") is not None and product_id is None:
                issues["cart_product_id_rejected"] += 1
            price = approved(item.get("price"), PRICE_RE)
            if item.get("price") is not None and item["price"] != "" and price is None:
                issues["cart_price_rejected"] += 1
            currency = item.get("currency")
            currency = approved(currency.upper(), CURRENCY_RE) if isinstance(currency, str) else None
            if item.get("currency") is not None and item["currency"] != "" and currency is None:
                issues["cart_currency_rejected"] += 1
            items.append({
                "event_id": event_ids[i], "event_type": event_types[i],
                "order_key": orders[i], "line_number": j,
                "product_id": product_id, "amount": amount, "currency": currency,
                "price_raw": price, "option_ids_json": clean_options(item.get("option"), issues, "cart_option"),
            })
    return pa.table(out), pa.Table.from_pylist(items, schema=ITEM_SCHEMA)

def run(source, output, secret_path):
    source, output, secret_path = (p.expanduser().resolve() for p in (source, output, secret_path))
    if output == source or source in output.parents:
        raise ValueError("Choose an output directory outside the source.")
    if output.exists() and any(output.iterdir()):
        raise FileExistsError("Output already contains files. Choose a new directory.")
    manifest = json.loads((source / "manifest.json").read_text())
    if not manifest.get("complete"):
        raise ValueError("Input conversion is incomplete.")
    if secret_path.stat().st_mode & 0o077:
        raise ValueError("HMAC key must be private (chmod 600).")
    secret = secret_path.read_bytes()
    if len(secret) != 32:
        raise ValueError("Missing original 32-byte HMAC key. Never regenerate it.")
    @functools.lru_cache(maxsize=100_000)
    def order_key(value):
        return hmac.new(secret, ("order\0" + value).encode(), hashlib.sha256).hexdigest() if value else None

    output.mkdir(parents=True, exist_ok=True)
    incomplete = output / "RUN_INCOMPLETE.txt"
    incomplete.write_text("Do not upload incomplete data.\n")
    for sub in ("events", "ip_geo", "cart_items"):
        (output / sub).mkdir()
    started = time.monotonic()
    totals = Counter()
    issues = Counter()
    item_events = Counter()
    event_files = sorted((source/"events").glob("*.parquet"))
    geo_files = sorted((source/"ip_geo").glob("*.parquet"))
    if len(event_files) != manifest["events_files"] or len(geo_files) != manifest["geo_files"]:
        raise ValueError("Input shard count does not match manifest.")
    for i, path in enumerate(event_files, 1):
        reader = pq.ParquetFile(path)
        ew = cw = None
        try:
            for batch in reader.iter_batches(columns=SOURCE_COLS, batch_size=25_000):
                events, items = transform_batch(batch, order_key, issues)
                if ew is None:
                    ew = pq.ParquetWriter(output/"events"/path.name, events.schema, compression="snappy")
                ew.write_table(events)
                totals["events"] += events.num_rows
                if items.num_rows:
                    if cw is None:
                        cw = pq.ParquetWriter(output/"cart_items"/path.name, ITEM_SCHEMA, compression="snappy")
                    cw.write_table(items)
                    totals["cart_items"] += items.num_rows
                    item_events.update(items["event_type"].to_pylist())
        finally:
            if ew is not None: ew.close()
            if cw is not None: cw.close()
        print(f"Events {i}/{len(event_files)} shards | {totals['events']:,} events", flush=True)

    # IP dimension already contains HMAC keys and offline geolocation attributes.
    for path in geo_files:
        reader = pq.ParquetFile(path)
        if set(reader.schema_arrow.names) != GEO_COLUMNS:
            raise ValueError("Unexpected columns in IP mapping; refusing to copy.")
        for batch in reader.iter_batches(columns=["ip_key"], batch_size=50_000):
            keys = batch.column(0)
            if not pc.all(pc.fill_null(pc.match_substring_regex(keys, KEY_RE), False)).as_py():
                raise ValueError("IP dimension contains a non-HMAC key.")
        shutil.copyfile(path, output/"ip_geo"/path.name)
        totals["unique_valid_ips"] += reader.metadata.num_rows

    # Explicit checks (not `assert`) so validation still runs under `python -O`.
    if totals["events"] != manifest["events"]:
        raise ValueError("event count mismatch")
    if totals["unique_valid_ips"] != manifest["unique_valid_ips"]:
        raise ValueError("geo count mismatch")
    for directory, counter in (("events", "events"), ("cart_items", "cart_items"), ("ip_geo", "unique_valid_ips")):
        actual = sum(pq.ParquetFile(p).metadata.num_rows for p in (output/directory).glob("*.parquet"))
        if actual != totals[counter]:
            raise ValueError(f"Output Parquet row count mismatch: {directory}")
    report = {
        "complete": True, **dict(totals), "cart_item_rows_by_event": dict(item_events),
        "issue_and_omission_counts": dict(issues),
        "parquet_files": {d:len(list((output/d).glob("*.parquet"))) for d in ("events","ip_geo","cart_items")},
        "parquet_bytes":sum(p.stat().st_size for p in output.rglob("*.parquet")),
        "seconds":round(time.monotonic()-started, 2),
        "privacy_note":"Pseudonymized, not anonymous. Never upload source data or the HMAC secret; private project and dataset authorization required.",
        "omitted":"Raw user-agent, URLs/hosts, local time, raw user/device/IP/order identifiers, free-text search/email, UTM strings, option labels and listing-filter values.",
        "device_type":"Coarse UA heuristic, not definitive.",
    }
    (output/"cloud_manifest.json").write_text(json.dumps(report,indent=2),encoding="utf-8")
    incomplete.unlink()
    print(f"Complete: {dict(totals)} | {output}",flush=True)

def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--source", type=Path, default=HOME/"glamira_parquet_full")
    p.add_argument("--output", type=Path, default=HOME/"glamira_cloud_ready")
    p.add_argument("--key", type=Path, default=HOME/".glamira_hmac.key")
    a = p.parse_args()
    os.umask(0o077)
    run(a.source, a.output, a.key)

if __name__ == "__main__":
    main()
