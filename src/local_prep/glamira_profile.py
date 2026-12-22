#!/usr/bin/env python3
"""Glamira Project 5: streaming BSON profiling and offline IP geolocation.

Python 3.10+. Install: python3 -m pip install pymongo IP2Location
Never extracts the entire archive or loads a DataFrame.
"""
from __future__ import annotations

import argparse
import csv
import ipaddress
import itertools
import json
import os
import re
import sqlite3
import struct
import sys
import tarfile
import time
from collections import Counter, defaultdict
from contextlib import closing, ExitStack, contextmanager
from dataclasses import dataclass, field
from pathlib import Path

from bson import BSON

DOWNLOADS = Path.home() / "Downloads"
ARCHIVE = DOWNLOADS / "glamira_ubl_oct2019_nov2019.tar.gz"
BIN = DOWNLOADS / "IP-COUNTRY-REGION-CITY.BIN"
MEMBER = "dump/countly/summary.bson"
INDEX_FIELDS = {"_id", "time_stamp", "device_id"}  # verified metadata
MISSING = object()
MAX_BSON_BYTES = 64 * 1024 * 1024
BATCH = 10_000
MAX_FIELD_EVENT_PAIRS = 200_000
MAX_EVENT_GROUPS = 1_000
MAX_FIELDS = 5_000


@contextmanager
def open_bson(path: Path, member_name: str):
    """Read an extracted BSON file or stream a single member from tar.gz."""
    if path.name.lower().endswith(".bson"):
        with path.open("rb") as f:
            yield f
        return
    with tarfile.open(path, mode="r|gz") as archive:
        for member in archive:
            name = member.name.removeprefix("./")
            if name == member_name or name.endswith("/" + member_name):
                if not member.isfile():
                    raise ValueError(f"Archive member is not a regular file: {name}")
                f = archive.extractfile(member)
                if f is None:
                    raise OSError(f"Cannot open archive member: {name}")
                print(f"BSON member: {name} ({member.size:,} bytes)", flush=True)
                with f:
                    yield f
                return
    raise FileNotFoundError(f"Could not find {member_name!r} in {path}")


def iter_bson(stream):
    """Read length-prefixed BSON documents, with a bound on corrupt sizes."""
    offset = 0
    while True:
        prefix = stream.read(4)
        if not prefix:
            return
        if len(prefix) != 4:
            raise ValueError(f"Truncated BSON length at byte {offset:,}")
        size = struct.unpack("<i", prefix)[0]
        if not 5 <= size <= MAX_BSON_BYTES:
            raise ValueError(f"Invalid BSON size {size:,} at byte {offset:,}")
        tail = stream.read(size - 4)
        if len(tail) != size - 4:
            raise ValueError(f"Truncated BSON document at byte {offset:,}")
        try:
            yield BSON(prefix + tail).decode()
        except Exception as exc:
            raise ValueError(f"BSON decode failed at byte {offset:,}: {exc}") from exc
        offset += size


def blank(value):
    return isinstance(value, str) and not value.strip()


def event_key(doc, event_field):
    v = doc.get(event_field, MISSING)
    if v is MISSING:
        return "missing_field", ""
    if v is None:
        return "explicit_null", ""
    if blank(v):
        return "blank_string", ""
    if not isinstance(v, str):
        return "non_string_event", ""
    return "event", v.strip()


@dataclass
class FieldStats:
    present: int = 0
    explicit_null: int = 0
    blank_string: int = 0
    types: Counter = field(default_factory=Counter)

    def observe(self, value):
        self.present += 1
        self.explicit_null += value is None
        self.blank_string += blank(value)
        self.types[type(value).__name__] += 1

    def merge(self, other):
        self.present += other.present
        self.explicit_null += other.explicit_null
        self.blank_string += other.blank_string
        self.types.update(other.types)

    def csv_values(self, total):
        missing = total - self.present
        null_count = missing + self.explicit_null
        return [
            total, self.present, missing, self.explicit_null, self.blank_string,
            null_count, round(100 * null_count / total, 6) if total else 0,
            json.dumps(dict(self.types), ensure_ascii=False, sort_keys=True),
        ]


STAT_HEADERS = [
    "total_documents", "present_count", "missing_count", "explicit_null_count",
    "blank_string_count", "null_count", "null_pct", "observed_type_counts_json",
]


def classify_ip(value):
    """Return (input status, canonical IP or None). Do not guess IP from lists."""
    if value is MISSING:
        return "missing_field", None
    if value is None:
        return "explicit_null", None
    if not isinstance(value, str):
        return "invalid_type", None
    s = value.strip()
    if not s:
        return "blank_string", None
    # No scope IDs, ports, X-Forwarded-For chains or hostnames.
    if "%" in s:
        return "invalid_ip", None
    try:
        address = ipaddress.ip_address(s)
    except ValueError:
        return "invalid_ip", None
    if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped:
        address = address.ipv4_mapped
    status = (
        "public_ip" if address.is_global and not address.is_multicast
        else "non_public_ip"
    )
    return status, str(address)


def csv_writer(stack, path, headers):
    f = stack.enter_context(path.open("w", encoding="utf-8-sig", newline=""))
    writer = csv.writer(f)
    writer.writerow(headers)
    return writer


def flush_ips(conn, pending):
    if pending:
        with conn:
            conn.executemany(
                """INSERT INTO ips(ip, input_status, event_count) VALUES (?, ?, ?)
                   ON CONFLICT(ip) DO UPDATE SET
                       event_count = event_count + excluded.event_count""",
                ((ip, status, count) for (ip, status), count in pending.items()),
            )
        pending.clear()


def record_value(record, name):
    if record is None:
        return ""
    v = record.get(name, "") if isinstance(record, dict) else getattr(record, name, "")
    return str(v).strip() if v is not None else ""


def clean_geo(value):
    if (
        value.lower() in {"", "-", "n/a", "unknown", "none"}
        or value.upper().startswith(("THIS PARAMETER", "INVALID IP", "IPV6 ADDRESS"))
    ):
        return ""
    return value


def geo_lookup(database, ip, input_status):
    """Do not invent geography for private or unsupported IP addresses."""
    if input_status == "non_public_ip":
        return "non_public_ip", "", "", "", ""
    record = database.get_all(ip)
    code_raw = record_value(record, "country_short")
    if "IPV6" in code_raw.upper() and ("MISSING" in code_raw.upper() or "SUPPORT" in code_raw.upper()):
        return "ipv6_not_supported", "", "", "", ""
    code = clean_geo(code_raw)
    if not re.fullmatch(r"[A-Z]{2}", code):
        return "not_found", "", "", "", ""
    country = clean_geo(record_value(record, "country_long"))
    region = clean_geo(record_value(record, "region"))
    city = clean_geo(record_value(record, "city"))
    status = "matched" if country and region and city else "partial_match"
    return status, code, country, region, city


def write_profile(out, totals, stats, fields, ip_quality):
    overall = defaultdict(FieldStats)
    for per_event in stats.values():
        for name, counts in per_event.items():
            overall[name].merge(counts)
    ordered_fields = sorted(fields)
    total_docs = sum(totals.values())
    with ExitStack() as stack:
        schema = csv_writer(stack, out / "schema.csv", ["field", *STAT_HEADERS])
        events = csv_writer(stack, out / "event_counts.csv",
                            ["event_kind", "event_type", "total_documents", "event_pct"])
        nulls = csv_writer(stack, out / "null_by_event.csv",
                           ["event_kind", "event_type", "field", *STAT_HEADERS])
        quality = csv_writer(stack, out / "ip_quality.csv",
                             ["event_kind", "event_type", "ip_input_status", "event_count", "event_pct"])
        for name in ordered_fields:
            schema.writerow([name, *overall[name].csv_values(total_docs)])
        for key, count in totals.most_common():
            events.writerow([*key, count, round(100 * count / total_docs, 6)])
            for name in ordered_fields:
                counts = stats[key].get(name, FieldStats())
                nulls.writerow([*key, name, *counts.csv_values(count)])
            for status, n in sorted(ip_quality[key].items()):
                quality.writerow([*key, status, n, round(100 * n / count, 6)])


def export_geolocation(out, conn, database):
    geo_counts = Counter()
    unique_ips = 0
    with ExitStack() as stack:
        writer = csv_writer(stack, out / "ip_geolocation.csv", [
            "ip", "ip_version", "event_count", "geo_status",
            "country_code", "country_name", "region", "city",
        ])
        for ip, status, count in conn.execute(
            "SELECT ip, input_status, event_count FROM ips ORDER BY ip"
        ):
            result = geo_lookup(database, ip, status)
            version = ipaddress.ip_address(ip).version
            writer.writerow([ip, version, count, *result])
            unique_ips += 1
            geo_counts[result[0]] += count
            if unique_ips % 10_000 == 0:
                print(f"Geolocation: {unique_ips:,} unique IPs processed", flush=True)
        summary = csv_writer(stack, out / "geo_summary.csv", ["geo_status", "event_count"])
        summary.writerows(sorted(geo_counts.items()))
    return unique_ips, dict(geo_counts)


def run(args):
    source = args.source.expanduser().resolve()
    out = args.output.expanduser().resolve()
    bin_path = args.bin.expanduser().resolve()
    if not source.is_file():
        raise FileNotFoundError(f"Source not found: {source}")
    if not args.skip_geo and not bin_path.is_file():
        raise FileNotFoundError(f"IP2Location BIN not found: {bin_path}")
    # Prevent accidental overwrite and make incomplete runs visible.
    if out.exists() and any(out.iterdir()):
        raise FileExistsError(f"Output directory must be empty: {out}")
    out.mkdir(parents=True, exist_ok=True)
    incomplete = out / "RUN_INCOMPLETE.txt"
    incomplete.write_text("This run has not completed. Do not treat outputs as final.\n")
    start = time.monotonic()
    totals = Counter()
    stats = defaultdict(dict)
    fields = set(INDEX_FIELDS) | {args.event_field, args.ip_field}
    ip_quality = defaultdict(Counter)
    pending = Counter()
    seen_pairs = 0
    total = 0
    unique_ips = None
    geo_counts = None
    with ExitStack() as stack:
        conn = database = None
        if not args.skip_geo:
            import IP2Location

            database = IP2Location.IP2Location(str(bin_path), "FILE_IO")
            stack.callback(database.close)
            # SQLite has a bounded page cache; distinct IPs live on disk.
            conn = stack.enter_context(closing(sqlite3.connect(out / "ip_work.sqlite")))
            conn.execute("PRAGMA cache_size = -8192")
            conn.execute("PRAGMA temp_store = FILE")
            conn.execute("""CREATE TABLE ips (
                ip TEXT PRIMARY KEY, input_status TEXT NOT NULL,
                event_count INTEGER NOT NULL
            ) WITHOUT ROWID""")

        with open_bson(source, args.member) as stream:
            docs = iter_bson(stream)
            with closing(docs):
                selected = itertools.islice(docs, args.limit) if args.limit else docs
                for doc in selected:
                    key = event_key(doc, args.event_field)
                    if key not in totals and len(totals) >= MAX_EVENT_GROUPS:
                        raise ValueError("Too many event groups; verify --event-field.")
                    totals[key] += 1
                    per_event = stats[key]
                    for name, value in doc.items():
                        if name not in fields:
                            if len(fields) >= MAX_FIELDS:
                                raise ValueError("Too many top-level fields; inspect schema.")
                            fields.add(name)
                        if name not in per_event:
                            seen_pairs += 1
                            if seen_pairs > MAX_FIELD_EVENT_PAIRS:
                                raise ValueError("Too many field/event combinations; inspect schema.")
                            per_event[name] = FieldStats()
                        per_event[name].observe(value)
                    status, ip = classify_ip(doc.get(args.ip_field, MISSING))
                    ip_quality[key][status] += 1
                    if conn is not None and ip is not None:
                        pending[(ip, status)] += 1
                    total += 1
                    if conn is not None and total % BATCH == 0:
                        flush_ips(conn, pending)
                    if total % args.progress == 0:
                        elapsed = max(time.monotonic() - start, 0.001)
                        print(f"Scanned {total:,} documents | {total / elapsed:,.0f} docs/s", flush=True)

        if total == 0:
            raise ValueError("No BSON documents were found.")

        write_profile(out, totals, stats, fields, ip_quality)
        if not any(kind == "event" for kind, _ in totals):
            print(f"WARNING: No nonblank string events found in {args.event_field!r}. "
                  "Inspect schema.csv and rerun with the correct --event-field.", file=sys.stderr)
        if not any(q["public_ip"] + q["non_public_ip"] for q in ip_quality.values()):
            print(f"WARNING: No valid IPs found in {args.ip_field!r}. "
                  "Inspect schema.csv and rerun with the correct --ip-field.", file=sys.stderr)

        if conn is not None:
            flush_ips(conn, pending)
            unique_ips, geo_counts = export_geolocation(out, conn, database)

    report = {
        "source": str(source),
        "member": args.member,
        "database": None if args.skip_geo else str(bin_path),
        "event_field": args.event_field,
        "ip_field": args.ip_field,
        "requested_limit": args.limit,
        "limit_reached": args.limit is not None and total == args.limit,
        "documents_scanned": total,
        "event_groups": len(totals),
        "fields_reported": len(fields),
        "metadata_index_fields": sorted(INDEX_FIELDS),
        "indexed_fields_observed": sorted(
            name for name in INDEX_FIELDS if any(name in s for s in stats.values())
        ),
        "unique_valid_ips": unique_ips,
        "geo_status_event_counts": geo_counts,
        "seconds": round(time.monotonic() - start, 2),
        "null_definition": "(missing_count + explicit_null_count) / total_documents * 100",
        "scope": "top-level BSON fields; blank strings counted separately",
        "complete": True,
    }
    (out / "run_summary.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    incomplete.unlink()
    print(f"Finished {total:,} documents in {report['seconds']:,.1f}s: {out}", flush=True)
    print("Top event groups:")
    for (kind, event), count in totals.most_common(20):
        print(f"  {event if kind == 'event' else '[' + kind + ']'}: {count:,}")


def positive_int(text):
    n = int(text)
    if n < 1:
        raise argparse.ArgumentTypeError("must be positive")
    return n


def parse_args():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--source", type=Path, default=ARCHIVE,
                   help="Path to tar.gz or extracted summary.bson")
    p.add_argument("--member", default=MEMBER, help="BSON member inside archive")
    p.add_argument("--bin", type=Path, default=BIN, help="IP2Location BIN file")
    p.add_argument("--output", type=Path, default=DOWNLOADS / "glamira_profile")
    p.add_argument("--event-field", default="collection", help="Top-level event column; verify first")
    p.add_argument("--ip-field", default="ip", help="Top-level IP column; verify first")
    p.add_argument("--limit", type=positive_int, help="Inspect only the first N documents")
    p.add_argument("--progress", type=positive_int, default=100_000)
    p.add_argument("--skip-geo", action="store_true",
                   help="Profile data and IP input quality only; no BIN needed")
    return p.parse_args()


if __name__ == "__main__":
    # Outputs contain IP data, so restrict newly created files to the local user.
    os.umask(0o077)
    try:
        run(parse_args())
    except KeyboardInterrupt:
        print("\nInterrupted. Any output marked RUN_INCOMPLETE is not final.", file=sys.stderr)
        sys.exit(130)
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        sys.exit(1)
