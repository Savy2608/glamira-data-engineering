#!/usr/bin/env python3
"""Local structural audit of Glamira Parquet nested JSON; never exports value samples."""
import argparse
import csv
import json
import os
import re
from collections import Counter, defaultdict
from pathlib import Path

import pyarrow.parquet as pq

ROOT = Path.home() / "Downloads"
FIELDS = ("option", "cart_products")
NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_-]{0,39}$")
EMAIL = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
IP_LIKE = re.compile(r"(?:\d{1,3}\.){3}\d{1,3}")
SENSITIVE_KEY = re.compile(
    r"email|e_mail|phone|address|first.?name|last.?name|full.?name|"
    r"customer.?name|password|token|session.?id|user.?id|device.?id|"
    r"ip.?address|^ip$|engraving|personaliz|free.?text|message|comment",
    re.I,
)

def audit_value(value, report):
    """Report only path names, value types and aggregate pattern indicators."""
    pending = [(value, "$", 0)]
    visited = 0
    while pending:
        obj, path, depth = pending.pop()
        visited += 1
        if visited > 4_000:
            report["indicators"]["node_limit_reached"] += 1
            break
        if path not in report["paths"] and len(report["paths"]) >= 300:
            path = "$.[other_path]"
        report["paths"][path][type(obj).__name__] += 1
        if isinstance(obj, str):
            if EMAIL.search(obj):
                report["indicators"]["email_like_value"] += 1
            if IP_LIKE.search(obj):
                report["indicators"]["ipv4_like_value"] += 1
            if "://" in obj and "?" in obj:
                report["indicators"]["url_with_query_like_value"] += 1
            if len(obj) > 200:
                report["indicators"]["long_string_gt_200"] += 1
        elif isinstance(obj, (dict, list)):
            if depth >= 6:
                if obj:
                    report["indicators"]["depth_limit_reached"] += 1
                continue
            if isinstance(obj, dict):
                for k, v in obj.items():
                    if SENSITIVE_KEY.search(str(k)):
                        report["indicators"]["sensitive_key_name"] += 1
                    # Suppress arbitrary/dynamic keys instead of exposing them.
                    key = k if isinstance(k, str) and NAME.fullmatch(k) else "[dynamic_key]"
                    pending.append((v, path + "." + key, depth + 1))
            else:
                for v in obj:
                    pending.append((v, path + "[]", depth + 1))

def run(source, null_stats, output, per_group):
    files = sorted(source.glob("*.parquet"))
    if not files:
        raise FileNotFoundError(f"No event .parquet files found in {source}")
    with null_stats.open(encoding="utf-8-sig", newline="") as f:
        targets = {
            (r["event_type"], r["field"]): min(per_group, int(r["present_count"]) - int(r["explicit_null_count"]))
            for r in csv.DictReader(f) if r["field"] in FIELDS
            and int(r["present_count"]) > int(r["explicit_null_count"])
        }
    if not targets:
        raise ValueError("No nested fields in null statistics; select the full-run CSV.")
    results = {
        key: {"sampled": 0, "target": target, "paths": defaultdict(Counter), "indicators": Counter()}
        for key, target in targets.items()
    }
    remaining = sum(targets.values())
    scanned = 0
    for path in files:
        if not remaining:
            break
        print(f"Inspecting {path.name}; {remaining} nested records still needed", flush=True)
        reader = pq.ParquetFile(path)
        for batch in reader.iter_batches(batch_size=8192, columns=["event_type", *[k + "_json" for k in FIELDS]]):
            # Stop when each event/field quota is filled, not after a fixed number of rows.
            for row in batch.to_pylist():
                scanned += 1
                event = row["event_type"]
                for field in FIELDS:
                    key = (event, field)
                    report = results.get(key)
                    raw = row[field + "_json"]
                    if report is None or report["sampled"] >= targets[key] or raw is None:
                        continue
                    report["sampled"] += 1
                    remaining -= 1
                    try:
                        value = json.loads(raw)
                    except (ValueError, TypeError, RecursionError):
                        report["indicators"]["invalid_json"] += 1
                        continue
                    audit_value(value, report)
                if not remaining:
                    break
            if not remaining:
                break
    payload = {
        "method": "bounded structural sample per event and nested field; no raw values exported",
        "source_rows_inspected": scanned,
        "sampled_nested_records": sum(r["sampled"] for r in results.values()),
        "all_sample_targets_met": remaining == 0,
        "privacy_note": "Pattern flags are not proof of absence or presence of PII. Review path names before sharing. Raw user_agent, hostnames and unreviewed nested values are not cleared by this audit.",
        "groups": [
            {"event_type": event, "field": field, "sampled": r["sampled"], "target": r["target"],
             "indicators": dict(r["indicators"]),
             "paths": {p: dict(c) for p, c in sorted(r["paths"].items())}}
            for (event, field), r in sorted(results.items())
        ],
    }
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("x", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, ensure_ascii=False)
    print(f"Audited {payload['sampled_nested_records']:,} nested records. Report: {output}")
    if remaining:
        print(f"WARNING: {remaining} sample targets were not filled.")

def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--events", type=Path, default=ROOT/"glamira_parquet_full"/"events")
    p.add_argument("--null-stats", type=Path, default=ROOT/"glamira_full"/"null_by_event.csv")
    p.add_argument("--output", type=Path, default=ROOT/"glamira_nested_audit.json")
    p.add_argument("--per-group", type=int, default=100)
    args = p.parse_args()
    if not 1 <= args.per_group <= 1000:
        p.error("--per-group must be between 1 and 1000")
    os.umask(0o077)
    if args.output.expanduser().exists():
        p.error("Output already exists; choose a new output name.")
    run(args.events.expanduser(), args.null_stats.expanduser(), args.output.expanduser(), args.per_group)

if __name__ == "__main__":
    main()
