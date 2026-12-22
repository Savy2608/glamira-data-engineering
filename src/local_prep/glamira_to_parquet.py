#!/usr/bin/env python3
"""Local staging for Glamira Project 5; requires glamira_profile.py beside this file.
Install pymongo and pyarrow in the existing environment.
Outputs events/*.parquet and ip_geo/*.parquet for a later Spark join on ip_key.
Do NOT upload the original source, IP CSV, secret key, or unaudited nested payloads.
"""
from __future__ import annotations
import argparse
import csv
import functools
import hashlib
import hmac
import itertools
import json
import math
import os
import secrets
import sys
import time
from collections import Counter
from contextlib import closing
from pathlib import Path
from urllib.parse import urlsplit

import pyarrow as pa
import pyarrow.parquet as pq
from bson import json_util
from glamira_profile import open_bson, iter_bson, classify_ip, MISSING

HOME = Path.home() / "Downloads"
EVENT_SCHEMA = pa.schema([
    ("event_id", pa.string()), ("event_type", pa.string()),
    ("time_stamp", pa.int64()), ("local_time", pa.string()),
    ("api_version", pa.string()), ("store_id", pa.string()),
    ("device_key", pa.string()), ("user_key", pa.string()), ("has_email", pa.bool_()),
    ("ip_key", pa.string()), ("ip_input_status", pa.string()),
    ("current_host", pa.string()), ("referrer_host", pa.string()),
    ("user_agent", pa.string()), ("resolution", pa.string()),
    ("product_id", pa.string()), ("viewing_product_id", pa.string()),
    ("cat_id", pa.string()), ("collect_id", pa.string()),
    ("order_id", pa.string()), ("price_raw", pa.string()), ("currency", pa.string()),
    ("is_paypal", pa.bool_()), ("has_search_term", pa.bool_()),
    ("recommendation", pa.bool_()), ("show_recommendation", pa.string()),
    ("recommendation_product_id", pa.string()),
    ("recommendation_clicked_position", pa.int64()),
    ("recommendation_product_position", pa.int64()),
    ("utm_source", pa.string()), ("utm_source_flag", pa.bool_()),
    ("utm_medium", pa.string()), ("utm_medium_flag", pa.bool_()),
    ("option_json", pa.string()), ("cart_products_json", pa.string()),
])
GEO_SCHEMA = pa.schema([
    ("ip_key", pa.string()), ("ip_version", pa.int8()),
    ("geo_status", pa.string()), ("country_code", pa.string()),
    ("country_name", pa.string()), ("region", pa.string()), ("city", pa.string()),
    ("source_event_count", pa.int64()),
])

def text(v):
    return v.strip() or None if isinstance(v, str) else None

def boolean(v):
    return v if isinstance(v, bool) else None

def integer(v):
    if isinstance(v, bool):
        return None
    if isinstance(v, int) and -(2**63) <= v < 2**63:
        return int(v)
    if isinstance(v, str):
        s = v.strip()
        if s and len(s) <= 20:
            try:
                i = int(s)
                return i if -(2**63) <= i < 2**63 else None
            except ValueError:
                pass
    return None

def identifier(v):
    if isinstance(v, str):
        return text(v)
    if isinstance(v, bool):
        return None
    if isinstance(v, int):
        return str(v)
    if isinstance(v, float) and math.isfinite(v) and v.is_integer() and abs(v) < 2**53:
        return str(int(v))
    return None

def hostname(v):
    if not isinstance(v, str) or not v.strip():
        return None
    try:
        # Export host only; omit path, query, fragment and user credentials.
        return urlsplit(v.strip()).hostname
    except ValueError:
        return None

def key_bytes(path):
    path = path.expanduser()
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as f:
            f.write(secrets.token_bytes(32))
    if path.stat().st_mode & 0o077:
        raise ValueError("Secret key permissions are not private. Run chmod 600 on the key file.")
    key = path.read_bytes()
    if len(key) != 32:
        raise ValueError("Expected a 32-byte local secret. Do not overwrite an existing key.")
    return key

def key_function(secret):
    @functools.lru_cache(maxsize=100_000)
    def digest(kind, value):
        if value is None:
            return None
        return hmac.new(secret, (kind + "\0" + value).encode("utf-8"), hashlib.sha256).hexdigest()
    return digest

class Shards:
    """Bounded record buffer and independent Parquet files with stable schemas."""
    def __init__(self, directory, schema, rows_per_file=500_000):
        self.directory = directory
        self.directory.mkdir(parents=True)
        self.schema = schema
        self.rows_per_file = rows_per_file
        self.buffer = []
        self.bytes = 0
        self.writer = None
        self.current_rows = 0
        self.total = 0
        self.paths = []
    def add(self, row):
        self.buffer.append(row)
        self.bytes += 512 + sum(len(v.encode("utf-8")) for v in row.values() if isinstance(v, str))
        if len(self.buffer) >= 25_000 or self.bytes >= 48*1024*1024:
            self.flush()
    def flush(self):
        if not self.buffer:
            return
        if self.writer is None:
            path = self.directory / f"part-{len(self.paths):05d}.parquet"
            self.writer = pq.ParquetWriter(path, self.schema, compression="snappy")
            self.paths.append(path)
        table = pa.Table.from_pylist(self.buffer, schema=self.schema)
        self.writer.write_table(table)
        self.total += table.num_rows
        self.current_rows += table.num_rows
        self.buffer.clear()
        self.bytes = 0
        if self.current_rows >= self.rows_per_file:
            self.writer.close()
            self.writer = None
            self.current_rows = 0
    def close(self):
        try:
            self.flush()
        finally:
            if self.writer is not None:
                self.writer.close()
                self.writer = None
    def verify(self):
        n = sum(pq.ParquetFile(x).metadata.num_rows for x in self.paths)
        if n != self.total:
            raise ValueError(f"Parquet row count mismatch: {self.directory}")
        return n

def event_row(doc, digest, issues, nested_shapes, omit_nested):
    ip_status, ip = classify_ip(doc.get("ip", MISSING))
    row = {k: text(doc.get(k)) for k in (
        "local_time", "api_version", "store_id", "user_agent", "resolution",
        "product_id", "viewing_product_id", "cat_id", "collect_id", "currency",
        "show_recommendation", "recommendation_product_id", "utm_source", "utm_medium",
    )}
    row.update({
        "event_id": str(doc["_id"]) if doc.get("_id") is not None else None,
        "event_type": text(doc.get("collection")),
        "time_stamp": integer(doc.get("time_stamp")),
        "device_key": digest("device", text(doc.get("device_id"))),
        "user_key": digest("user", text(doc.get("user_id_db"))),
        "has_email": text(doc.get("email_address")) is not None,
        "ip_key": digest("ip", ip),
        "ip_input_status": ip_status,
        "current_host": hostname(doc.get("current_url")),
        "referrer_host": hostname(doc.get("referrer_url")),
        "order_id": identifier(doc.get("order_id")),
        "price_raw": text(doc.get("price")),
        "is_paypal": boolean(doc.get("is_paypal")),
        "has_search_term": text(doc.get("key_search")) is not None,
        "recommendation": boolean(doc.get("recommendation")),
        "recommendation_clicked_position": integer(doc.get("recommendation_clicked_position")),
        "recommendation_product_position": integer(doc.get("recommendation_product_position")),
        "utm_source_flag": boolean(doc.get("utm_source")),
        "utm_medium_flag": boolean(doc.get("utm_medium")),
    })
    for k in ("order_id", "recommendation_clicked_position", "recommendation_product_position", "time_stamp"):
        v = doc.get(k)
        if v is not None and not (isinstance(v, str) and not v.strip()) and row[k] is None:
            issues[k + "_unparsed"] += 1
    for k in ("option", "cart_products"):
        v = doc.get(k)
        if v is not None:
            nested_shapes[k + ":" + type(v).__name__] += 1
        row[k + "_json"] = None if omit_nested or v is None else json_util.dumps(
            v, ensure_ascii=False, separators=(",", ":")
        )
    return row

def run(args):
    out = args.output.expanduser().resolve()
    source = args.source.expanduser().resolve()
    geo_csv = args.geo_csv.expanduser().resolve()
    if not source.is_file() or not geo_csv.is_file():
        raise FileNotFoundError("Check --source and --geo-csv paths.")
    if out.exists() and any(out.iterdir()):
        raise FileExistsError(f"Choose a new empty output folder: {out}")
    out.mkdir(parents=True, exist_ok=True)
    # Keep key outside the uploadable output directory.
    key_path = args.key.expanduser().resolve()
    if key_path == out or out in key_path.parents:
        raise ValueError("The secret key must be outside the output directory.")
    digest = key_function(key_bytes(key_path))
    marker = out / "RUN_INCOMPLETE.txt"
    marker.write_text("Do not upload outputs from an incomplete run.\n")
    clock = time.monotonic()
    events = Shards(out / "events", EVENT_SCHEMA)
    geo = Shards(out / "ip_geo", GEO_SCHEMA)
    counts, ips, issues, shapes, statuses = Counter(), Counter(), Counter(), Counter(), Counter()
    ts_min = ts_max = None
    total = geo_event_sum = 0
    with open_bson(source, "dump/countly/summary.bson") as stream, closing(iter_bson(stream)) as records:
        selected = itertools.islice(records, args.limit) if args.limit else records
        for doc in selected:
            row = event_row(doc, digest, issues, shapes, args.omit_nested)
            events.add(row)
            counts[row["event_type"] or "(missing)"] += 1
            ips[row["ip_input_status"]] += 1
            ts = row["time_stamp"]
            if ts is not None:
                ts_min = ts if ts_min is None else min(ts_min, ts)
                ts_max = ts if ts_max is None else max(ts_max, ts)
            total += 1
            if total % 500_000 == 0:
                print(f"Events converted: {total:,}", flush=True)
    events.close()
    if not total:
        raise ValueError("No event records.")
    with geo_csv.open(encoding="utf-8-sig", newline="") as f:
        for src in csv.DictReader(f):
            status, ip = classify_ip(src["ip"])
            if ip is None or status not in {"public_ip", "non_public_ip"}:
                raise ValueError("Invalid IP in geolocation mapping.")
            count = int(src["event_count"])
            if count <= 0:
                raise ValueError("Invalid IP event count in geolocation mapping.")
            geo.add({
                "ip_key": digest("ip", ip), "ip_version": int(src["ip_version"]),
                "geo_status": src["geo_status"], "country_code": text(src["country_code"]),
                "country_name": text(src["country_name"]), "region": text(src["region"]),
                "city": text(src["city"]), "source_event_count": count,
            })
            statuses[src["geo_status"]] += count
            geo_event_sum += count
            if (geo.total + len(geo.buffer)) % 500_000 == 0:
                print(f"IP mapping rows converted: {geo.total + len(geo.buffer):,}", flush=True)
    geo.close()
    valid_events = ips["public_ip"] + ips["non_public_ip"]
    if geo_event_sum != valid_events:
        raise ValueError(f"IP mapping covers {geo_event_sum:,} events, but input contains "
                         f"{valid_events:,} valid-IP events. Select the matching sample/full CSV.")
    # The original profiler's summary is expected beside the IP mapping.
    profile_path = geo_csv.parent / "run_summary.json"
    if profile_path.is_file():
        report = json.loads(profile_path.read_text())
        if not report.get("complete") or report["documents_scanned"] != total:
            raise ValueError("Event count does not match the completed profiling run.")
        if report["unique_valid_ips"] != geo.total or report["geo_status_event_counts"] != dict(statuses):
            raise ValueError("IP mapping does not match profiling summary.")
    if events.verify() != total or geo.verify() != geo.total:
        raise ValueError("Output verification failed.")
    manifest = {
        "complete": True, "events": total, "unique_valid_ips": geo.total,
        "event_counts": dict(counts), "ip_input_status": dict(ips),
        "geo_status_event_counts": dict(statuses), "geo_event_total": geo_event_sum,
        "time_stamp_min": ts_min, "time_stamp_max": ts_max,
        "timestamp_unit": "not inferred; inspect min/max before Spark conversion",
        "nested_types": dict(shapes), "nested_json_included": not args.omit_nested,
        "unparsed_nonblank_values": dict(issues),
        "events_files": len(events.paths), "geo_files": len(geo.paths),
        "parquet_bytes": sum(x.stat().st_size for x in events.paths + geo.paths),
        "seconds": round(time.monotonic() - clock, 2),
        "privacy_review_required": True,
    }
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2))
    marker.unlink()
    print(f"Finished {total:,} events; {geo.total:,} unique valid IP rows.")
    print(f"Parquet output: {out}")
    print("Review nested data and user-agent values before any cloud upload.")

def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--source", type=Path, default=HOME/"glamira_ubl_oct2019_nov2019.tar.gz")
    p.add_argument("--geo-csv", type=Path, default=HOME/"glamira_full"/"ip_geolocation.csv")
    p.add_argument("--output", type=Path, default=HOME/"glamira_parquet")
    p.add_argument("--key", type=Path, default=HOME/".glamira_hmac.key")
    p.add_argument("--limit", type=int)
    p.add_argument("--omit-nested", action="store_true", help="Exclude nested payloads from staging")
    args = p.parse_args()
    if args.limit is not None and args.limit < 1:
        p.error("--limit must be positive.")
    os.umask(0o077)
    try:
        run(args)
    except KeyboardInterrupt:
        print("Interrupted; RUN_INCOMPLETE means output is not valid.", file=sys.stderr)
        return 130
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    return 0

if __name__ == "__main__":
    sys.exit(main())
