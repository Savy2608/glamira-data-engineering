#!/usr/bin/env python3
"""Recover price/currency tokens lost by the initial strict cloud staging validator.
Read only relevant event types from existing Parquet; write two small lookup tables.
Keep ambiguous currency symbols and locale-specific price strings; do not guess ISO codes or amounts.
"""
import argparse
import html
import json
import os
import re
import unicodedata as ud
from collections import Counter
from pathlib import Path

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

HOME = Path.home() / "Downloads"
EVENT_SCHEMA = pa.schema([("event_id", pa.string()),
                         ("currency_token", pa.string()), ("price_text", pa.string())])
CART_SCHEMA = pa.schema([("event_id", pa.string()), ("line_number", pa.int64()),
                        ("currency_token", pa.string()), ("price_text", pa.string())])

def normalized(v):
    if not isinstance(v, str):
        return None
    s = ud.normalize("NFKC", html.unescape(html.unescape(v)))
    return " ".join(s.split()) or None

def currency_token(value):
    s = normalized(value)
    if not s or len(s) > 16:
        return None
    if all(ch.isalpha() or ud.category(ch) == "Sc" or ch in " .-" for ch in s):
        return s
    return None

def price_text(value):
    s = normalized(value)
    if not s or len(s) > 64:
        return None
    digits = sum(ch.isascii() and ch.isdigit() for ch in s)
    if not 1 <= digits <= 12:
        return None
    if not all(ch.isalpha() or (ch.isdigit() and ch.isascii()) or
               ud.category(ch) == "Sc" or ch in " .,'+-()" for ch in s):
        return None
    # Reject long free text, never assume comma or dot is the decimal separator.
    words = re.findall(r"[^\W\d_]+", s, re.UNICODE)
    if any(len(w) > 4 for w in words) or len(words) > 2:
        return None
    return s

def money(value, price, stats):
    cur, amount = currency_token(value), price_text(price)
    for k, before, after in (("currency", value, cur), ("price", price, amount)):
        if normalized(before) is None:
            stats[k + "_missing_or_blank"] += 1
        elif after is None:
            stats[k + "_rejected"] += 1
        else:
            stats[k + "_retained"] += 1
    return cur, amount

def write_rows(path, rows, schema):
    path.mkdir(parents=True)
    table = pa.Table.from_pylist(rows, schema=schema)
    pq.write_table(table, path/"part-00000.parquet", compression="snappy")
    if pq.ParquetFile(path/"part-00000.parquet").metadata.num_rows != len(rows):
        raise ValueError(f"Row count verification failed: {path}")

def run(source, cloud, output):
    source, cloud, output = [p.expanduser().resolve() for p in (source, cloud, output)]
    if output.exists() and any(output.iterdir()):
        raise FileExistsError("Choose a new empty output folder.")
    if output == source or output == cloud or source in output.parents or cloud in output.parents:
        raise ValueError("Use a separate output directory.")
    m = json.loads((source/"manifest.json").read_text())
    c = json.loads((cloud/"cloud_manifest.json").read_text())
    if not m.get("complete") or not c.get("complete") or m["events"] != c["events"]:
        raise ValueError("Source and cloud manifests must match and be complete.")
    data = ds.dataset(source/"events", format="parquet")
    output.mkdir(parents=True, exist_ok=True)
    marker = output/"RUN_INCOMPLETE.txt"
    marker.write_text("Do not upload until complete.\n")
    events, items = [], []
    token_events, token_items = Counter(), Counter()
    price_patterns, cart_patterns = Counter(), Counter()
    stats_e, stats_c = Counter(), Counter()
    seen_events, seen_items = set(), set()

    print("Reading add-to-cart money fields...", flush=True)
    for batch in data.to_batches(
        filter=ds.field("event_type") == "add_to_cart_action",
        columns=["event_id","currency","price_raw"], batch_size=25_000,
    ):
        for row in batch.to_pylist():
            eid = row["event_id"]
            if eid is None or eid in seen_events:
                raise ValueError("Missing or duplicate event_id in money table.")
            seen_events.add(eid)
            cur, price = money(row["currency"], row["price_raw"], stats_e)
            events.append({"event_id":eid, "currency_token":cur, "price_text":price})
            if cur is not None: token_events[cur] += 1
            if price is not None: price_patterns[re.sub(r"[0-9]+","9",price)] += 1

    print("Reading checkout-success product money fields...", flush=True)
    for batch in data.to_batches(
        filter=ds.field("event_type") == "checkout_success",
        columns=["event_id","cart_products_json"], batch_size=25_000,
    ):
        for row in batch.to_pylist():
            raw = row["cart_products_json"]
            if raw is None:
                continue
            try:
                cart = json.loads(raw)
            except (ValueError, TypeError, RecursionError):
                stats_c["cart_json_parse_error"] += 1
                continue
            if not isinstance(cart,list):
                stats_c["cart_not_list"] += 1
                continue
            for j, item in enumerate(cart,1):
                # The same line-number rule as glamira_cloud_ready.py.
                if not isinstance(item,dict):
                    stats_c["cart_invalid_item"] += 1
                    continue
                eid = row["event_id"]
                key = (eid,j)
                if eid is None or key in seen_items:
                    raise ValueError("Missing or duplicate cart money join key.")
                seen_items.add(key)
                cur, price = money(item.get("currency"),item.get("price"),stats_c)
                items.append({"event_id":eid,"line_number":j,"currency_token":cur,"price_text":price})
                if cur is not None: token_items[cur] += 1
                if price is not None: cart_patterns[re.sub(r"[0-9]+","9",price)] += 1

    expected_events = m["event_counts"].get("add_to_cart_action",0)
    expected_items = c["cart_item_rows_by_event"].get("checkout_success",0)
    if len(events) != expected_events or len(items) != expected_items:
        raise ValueError(f"Patch counts mismatch: events {len(events)}/{expected_events}, items {len(items)}/{expected_items}.")
    write_rows(output/"event_money",events,EVENT_SCHEMA)
    write_rows(output/"cart_money",items,CART_SCHEMA)
    report = {
        "complete":True,
        "event_money_rows":len(events),"cart_money_rows":len(items),
        "event_money_quality":dict(stats_e),"cart_money_quality":dict(stats_c),
        "event_currency_tokens":dict(token_events.most_common(50)),
        "cart_currency_tokens":dict(token_items.most_common(50)),
        "event_currency_other_retained":sum(n for _,n in token_events.most_common()[50:]),
        "cart_currency_other_retained":sum(n for _,n in token_items.most_common()[50:]),
        "event_price_format_patterns":dict(price_patterns.most_common(30)),
        "cart_price_format_patterns":dict(cart_patterns.most_common(30)),
        "note":"Original currency symbols/locale formatted prices preserved as bounded tokens. No currency conversion or decimal interpretation performed. Join by event_id; cart items also require line_number.",
    }
    (output/"money_manifest.json").write_text(json.dumps(report,indent=2,ensure_ascii=False),encoding="utf-8")
    marker.unlink()
    print(f"Complete: {len(events):,} add-to-cart money rows, {len(items):,} successful checkout item money rows.")
    print(output)

def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--source",type=Path,default=HOME/"glamira_parquet_full")
    p.add_argument("--cloud",type=Path,default=HOME/"glamira_cloud_ready")
    p.add_argument("--output",type=Path,default=HOME/"glamira_money_patch")
    a=p.parse_args()
    os.umask(0o077)
    run(a.source,a.cloud,a.output)

if __name__ == "__main__":
    main()
