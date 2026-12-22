#!/usr/bin/env python3
"""Extract distinct product IDs and the product-page URLs seen with them in the raw BSON.

Local only. Query strings and fragments are dropped, and only Glamira product pages are kept.
Course rule: use product_id, or viewing_product_id when product_id is missing, with current_url.
For product_view_all_recommend_clicked, use viewing_product_id with referrer_url.
"""
from __future__ import annotations

import argparse
import csv
import json
import multiprocessing as mp
import os
import re
import struct
import sys
import time
from collections import Counter, defaultdict, deque
from pathlib import Path
from urllib.parse import unquote, urlsplit

import bson

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "local_prep"))
from glamira_profile import MAX_BSON_BYTES, MEMBER, open_bson  # noqa: E402

CURRENT_URL_EVENTS = (
    "view_product_detail", "select_product_option", "select_product_option_quality",
    "add_to_cart_action", "product_detail_recommendation_visible",
    "product_detail_recommendation_noticed",
)
REFERRER_EVENT = "product_view_all_recommend_clicked"
EVENTS = (*CURRENT_URL_EVENTS, REFERRER_EVENT)
# Encoded string field: type byte, name, NUL, int32 length, value, NUL. Avoids decoding other events.
MARKERS = {b"\x02collection\x00" + struct.pack("<i", len(e) + 1) + e.encode() + b"\x00" for e in EVENTS}
MARKER_RE = re.compile(b"|".join(re.escape(m) for m in sorted(MARKERS)))
ID_RE = re.compile(r"[A-Za-z0-9_-]{1,80}")
# Public storefronts only; other subdomains such as test hosts are ignored.
HOST_RE = re.compile(r"(?:www\.)?glamira\.(?:[a-z]{2,3}|co\.[a-z]{2}|com\.[a-z]{2})")
# Storefronts whose root path uses English product names (language folders are excluded).
ENGLISH_HOSTS = {"www.glamira." + x for x in ("com", "co.uk", "com.au", "ca", "ie", "co.nz", "co.za", "sg", "in")}
CHUNK = 32 * 1024 * 1024


def clean_id(value):
    if isinstance(value, bool) or value is None:
        return None
    text = str(value).strip() if isinstance(value, (str, int)) else ""
    return text if ID_RE.fullmatch(text) else None


def product_id(doc):
    """Return (id, source field). Falls back only when product_id is missing or blank."""
    if doc.get("collection") != REFERRER_EVENT:
        raw = doc.get("product_id")
        if raw is not None and str(raw).strip():
            return clean_id(raw), "product_id"
    return clean_id(doc.get("viewing_product_id")), "viewing_product_id"


def product_page(url):
    """Return a normalized https URL without query or fragment, or None if not a product page."""
    if not isinstance(url, str):
        return None
    try:
        parts = urlsplit(url.strip())
        host = (parts.hostname or "").lower()
    except ValueError:
        return None
    if parts.scheme not in ("http", "https") or not HOST_RE.fullmatch(host):
        return None
    path = parts.path
    if not path.endswith(".html") or len(path) > 300 or path.count("/") > 2:
        return None
    return f"https://{host}{path}"


def is_english(url):
    parts = urlsplit(url)
    return parts.hostname in ENGLISH_HOSTS and parts.path.count("/") == 1


def slug(url):
    return unquote(urlsplit(url).path.rsplit("/", 1)[-1][:-5]).strip().lower()


def process(buffer):
    """Count events and URLs for one buffer of complete BSON documents."""
    events, pages, issues = Counter(), Counter(), Counter()
    pos, end = 0, len(buffer)
    while pos < end:
        size = struct.unpack_from("<i", buffer, pos)[0]
        raw = buffer[pos:pos + size]
        pos += size
        issues["documents"] += 1
        if not MARKER_RE.search(raw):
            continue
        doc = bson.decode(raw)
        event = doc.get("collection")
        if event not in EVENTS:
            continue
        pid, source = product_id(doc)
        if pid is None:
            issues["missing_or_invalid_product_id"] += 1
            continue
        issues["id_from_" + source] += 1
        events[pid, event] += 1
        url = doc.get("referrer_url" if event == REFERRER_EVENT else "current_url")
        page = product_page(url)
        if page:
            pages[pid, page] += 1
        else:
            issues["url_missing" if not url else "url_not_product_page"] += 1
    return events, pages, issues


def buffers(stream, chunk=CHUNK):
    """Split the stream on document boundaries, with the same size checks as the v1 profiler."""
    rest = b""
    while True:
        data = stream.read(chunk)
        if not data:
            if rest:
                raise ValueError("Truncated BSON document at end of source.")
            return
        data = rest + data
        pos, n = 0, len(data)
        while n - pos >= 4:
            size = struct.unpack_from("<i", data, pos)[0]
            if not 5 <= size <= MAX_BSON_BYTES:
                raise ValueError(f"Invalid BSON size {size}")
            if pos + size > n:
                break
            pos += size
        if pos:
            yield data[:pos]
        rest = data[pos:]


def top_slug(names):
    """Return the most-seen page name and its share of page events."""
    if not names:
        return "", ""
    name, n = min(names.items(), key=lambda x: (-x[1], x[0]))
    return name, round(n / sum(names.values()), 4)


def summarize(events, pages, max_urls):
    """One row per product, and up to max_urls page rows per product ranked by event count."""
    by_product, urls = defaultdict(Counter), defaultdict(Counter)
    for (pid, event), n in events.items():
        by_product[pid][event] += n
    for (pid, url), n in pages.items():
        urls[pid][url] += n
    products, candidates = [], []
    for pid in sorted(by_product):
        ranked = sorted(urls[pid].items(), key=lambda x: (-x[1], x[0]))
        english, anywhere = Counter(), Counter()
        for url, n in ranked:
            anywhere[slug(url)] += n
            if is_english(url):
                english[slug(url)] += n
        name, share = top_slug(english)
        any_name, any_share = top_slug(anywhere)
        products.append({
            "product_id": pid, "source_events": sum(by_product[pid].values()),
            "distinct_page_urls": len(ranked), "page_url_events": sum(n for _, n in ranked),
            "url_slug_2020": name, "url_slug_share": share,
            "url_slug_any_store": any_name, "url_slug_any_store_share": any_share,
            **{e: by_product[pid][e] for e in EVENTS},
        })
        # Try the most-seen English page first, then the most-seen pages from any store.
        first = next((x for x in ranked if is_english(x[0])), None)
        ranked = [first, *(x for x in ranked if x != first)] if first else ranked
        candidates += [{"product_id": pid, "rank": i, "url": url, "event_count": n}
                       for i, (url, n) in enumerate(ranked[:max_urls], 1)]
    return products, candidates


def write_csv(path, rows, fields):
    with path.open("x", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def run(source, output, workers, max_urls):
    source, output = source.expanduser().resolve(), output.expanduser().resolve()
    if output.exists() and any(output.iterdir()):
        raise FileExistsError(f"Output directory must be empty: {output}")
    output.mkdir(parents=True, exist_ok=True)
    marker = output / "RUN_INCOMPLETE.txt"
    marker.write_text("Do not use output from an incomplete run.\n")
    started = time.monotonic()
    events, pages, issues = Counter(), Counter(), Counter()
    with open_bson(source, MEMBER) as stream, mp.get_context("spawn").Pool(workers) as pool:
        pending = deque()

        def collect():
            for total, part in zip((events, pages, issues), pending.popleft().get(), strict=True):
                total.update(part)

        for buffer in buffers(stream):
            pending.append(pool.apply_async(process, (buffer,)))
            if len(pending) >= workers * 2:  # bound memory
                collect()
        while pending:
            collect()
    products, candidates = summarize(events, pages, max_urls)
    if not products:
        raise ValueError("No product events found.")
    write_csv(output / "products.csv", products, list(products[0]))
    write_csv(output / "url_candidates.csv", candidates, ["product_id", "rank", "url", "event_count"])
    by_event = Counter()
    for (_, event), n in events.items():
        by_event[event] += n
    summary = {
        "complete": True, "documents_scanned": issues.pop("documents"),
        "distinct_product_ids": len(products),
        "products_with_page_url": sum(p["distinct_page_urls"] > 0 for p in products),
        "products_with_english_slug": sum(bool(p["url_slug_2020"]) for p in products),
        "distinct_product_page_pairs": len(pages), "url_candidates_written": len(candidates),
        "events_with_product_id": dict(by_event), "counts": dict(issues),
        "seconds": round(time.monotonic() - started, 2),
    }
    (output / "extract_summary.json").write_text(json.dumps(summary, indent=2))
    marker.unlink()
    print(json.dumps(summary, indent=2))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--source", type=Path, required=True, help="tar.gz archive or extracted summary.bson")
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--workers", type=int, default=max(1, min(8, (os.cpu_count() or 2) - 2)))
    p.add_argument("--max-urls", type=int, default=5, help="Page URLs kept per product")
    a = p.parse_args()
    if a.workers < 1 or a.max_urls < 1:
        p.error("--workers and --max-urls must be positive")
    os.umask(0o077)
    run(a.source, a.output, a.workers, a.max_urls)


if __name__ == "__main__":
    main()
