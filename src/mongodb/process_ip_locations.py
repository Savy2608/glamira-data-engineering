#!/usr/bin/env python3
"""Course IP step: read unique IPs from MongoDB, geolocate offline, store a collection and a CSV.

Run on the private VM. The connection string comes from MONGO_URI, never from an argument.
Reuses the v1 IP classification and lookup rules so results can be reconciled with v1.
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import sys
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "local_prep"))
from glamira_profile import classify_ip, geo_lookup  # noqa: E402

FIELDS = ("ip", "input_status", "event_count", "geo_status", "country_code", "country_name", "region", "city")


def unique_ips(collection):
    """Group on the server; `distinct` would exceed MongoDB's 16 MB result limit here."""
    counts, rejected = Counter(), Counter()
    pipeline = [{"$group": {"_id": "$ip", "n": {"$sum": 1}}}]
    for row in collection.aggregate(pipeline, allowDiskUse=True):
        status, ip = classify_ip(row["_id"])
        if ip is None:
            rejected[status] += row["n"]
        else:
            counts[ip, status] += row["n"]  # different spellings of one address are merged
    return counts, rejected


def locate(counts, database):
    for (ip, status), n in sorted(counts.items()):
        geo, code, country, region, city = geo_lookup(database, ip, status)
        yield dict(zip(FIELDS, (ip, status, n, geo, code, country, region, city), strict=True))


def run(db, database, output, source="summary", target="ip_locations", batch=10_000):
    if target in db.list_collection_names():
        raise FileExistsError(f"Collection {target} already exists; choose another --target.")
    staging = target + "_incomplete"
    db[staging].drop()  # only ever holds a previous interrupted run of this script
    counts, rejected = unique_ips(db[source])
    if not counts:
        raise ValueError("No valid IPs found; check the database and collection names.")
    statuses, rows, pending = Counter(), 0, []
    with output.open("x", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS)
        writer.writeheader()
        for row in locate(counts, database):
            writer.writerow(row)
            pending.append({"_id": row["ip"], **row})
            statuses[row["geo_status"]] += row["event_count"]
            rows += 1
            if len(pending) == batch:
                db[staging].insert_many(pending, ordered=False)
                pending = []
        if pending:
            db[staging].insert_many(pending, ordered=False)
    if db[staging].count_documents({}) != rows:
        raise RuntimeError("Inserted row count mismatch")
    db[staging].rename(target)
    return {"unique_valid_ips": rows, "events_with_valid_ip": sum(statuses.values()),
            "events_by_geo_status": dict(statuses), "events_with_rejected_ip": dict(rejected)}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--bin", type=Path, required=True, help="IP2Location BIN file")
    p.add_argument("--output", type=Path, required=True, help="New CSV file; contains raw IPs, keep private")
    p.add_argument("--database", default="countly")
    p.add_argument("--target", default="ip_locations")
    a = p.parse_args()
    uri = os.environ.get("MONGO_URI")
    if not uri:
        p.error("Set MONGO_URI")
    os.umask(0o077)
    import IP2Location
    from pymongo import MongoClient
    geo = IP2Location.IP2Location(str(a.bin.expanduser()), "FILE_IO")
    with MongoClient(uri) as client:
        print(json.dumps(run(client[a.database], geo, a.output.expanduser(), target=a.target), indent=2))


if __name__ == "__main__":
    main()
