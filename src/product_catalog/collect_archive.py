#!/usr/bin/env python3
"""Collect GLAMIRA product pages archived by Common Crawl, a public web archive.

Sends no request to GLAMIRA. Only byte ranges of Common Crawl's static index and archive files are
read, at a limited rate. A page is kept only when it states the product ID itself. Page HTML is never
saved, because archived pages can contain other people's data.

  index    list archived pages for every storefront seen in the event data
  collect  read one page per product, sold products first, with a checkpoint
"""
from __future__ import annotations

import argparse
import csv
import http.client
import json
import os
import re
import sqlite3
import sys
import threading
import time
import urllib.error
import urllib.request
import zlib
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timezone
from html import unescape
from pathlib import Path
from urllib.parse import unquote, urlsplit

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent))
from crawl_products import USER_AGENT, parse_product, prioritize  # noqa: E402
from extract_candidates import HOST_RE, ID_RE  # noqa: E402

BASE = "https://data.commoncrawl.org/"
# Crawls around the event period (April 1 to June 4, 2020), nearest first.
CRAWLS = ("CC-MAIN-2020-24", "CC-MAIN-2020-16", "CC-MAIN-2020-29", "CC-MAIN-2020-10", "CC-MAIN-2020-34",
          "CC-MAIN-2020-05", "CC-MAIN-2020-40", "CC-MAIN-2019-51", "CC-MAIN-2020-45", "CC-MAIN-2019-47",
          "CC-MAIN-2020-50")
ENGLISH = {"www.glamira.com", "www.glamira.co.uk", "www.glamira.com.au", "www.glamira.ca", "www.glamira.ie",
           "www.glamira.co.nz", "www.glamira.co.za", "www.glamira.sg", "www.glamira.in"}
MIDPOINT = datetime(2020, 5, 3)
HEAD_BYTES = 40_000  # product facts sit near the top of the page; the full record is read only if needed
FIELDS = ("name", "sku", "category", "image_url", "brand", "price", "currency")
SCHEMA = pa.schema([("product_id", pa.string()), ("status", pa.string()), *[(f, pa.string()) for f in FIELDS],
                    ("missing_fields", pa.string()), ("page_language", pa.string()), ("source_url", pa.string()),
                    ("captured_at_utc", pa.string()), ("archive_crawl", pa.string()), ("archive_file", pa.string()),
                    ("archive_offset", pa.int64()), ("collected_at_utc", pa.string())])
COLUMNS = SCHEMA.names


class ArchiveUnavailable(RuntimeError):
    """The archive keeps refusing or failing. Stop; a later run resumes."""


class Archive:
    """Rate-limited range reader shared by all workers."""
    def __init__(self, interval=0.25, retries=5, opener=urllib.request.urlopen, sleep=time.sleep):
        self.interval, self.retries, self.opener, self.sleep = interval, retries, opener, sleep
        self.lock, self.next, self.requests, self.bytes = threading.Lock(), 0.0, 0, 0

    def _wait(self):
        with self.lock:
            now = time.monotonic()
            start = max(now, self.next)
            self.next = start + self.interval
            self.requests += 1
        self.sleep(max(0.0, start - now))

    def read(self, path, first, last):
        """Return (bytes, total file size)."""
        problem = None
        for attempt in range(self.retries + 1):
            self._wait()
            request = urllib.request.Request(BASE + path, headers={"User-Agent": USER_AGENT,
                                                                   "Range": f"bytes={first}-{last}"})
            try:
                with self.opener(request, timeout=40) as r:
                    data, total = r.read(), int(r.headers["Content-Range"].rsplit("/", 1)[1])
                self.bytes += len(data)
                return data, total
            except urllib.error.HTTPError as exc:
                if exc.code == 404:
                    raise
                problem = f"HTTP {exc.code}"
            except (OSError, http.client.HTTPException) as exc:  # includes a connection cut mid-response
                problem = type(exc).__name__
            if attempt < self.retries:
                pause = 5 * 2 ** attempt
                with self.lock:  # slow every worker down, not only this one
                    self.next = max(self.next, time.monotonic() + pause)
        raise ArchiveUnavailable(problem)


def surt_prefix(host):
    return ",".join(reversed(host.removeprefix("www.").split("."))) + ")/"


class Index:
    """Binary search in one crawl's sorted cluster.idx, then read only the matching index blocks."""
    def __init__(self, archive, crawl):
        self.archive, self.root, self.probes = archive, f"cc-index/collections/{crawl}/indexes/", {}
        self.size = archive.read(self.root + "cluster.idx", 0, 0)[1]

    def _probe(self, position):
        if position not in self.probes:
            size, lines = 3000, []
            while len(lines) < 3 and position + size // 4 < self.size:  # some index keys are very long URLs
                end = min(self.size, position + size)
                lines = self.archive.read(self.root + "cluster.idx", position, end - 1)[0].split(b"\n", 2)
                size *= 4
            self.probes[position] = lines[1].decode("utf-8", "replace") if len(lines) > 1 else "\x7f"
        return self.probes[position]

    def blocks(self, prefix):
        low, high = 0, self.size
        while high - low > 100_000:
            middle = (low + high) // 2
            if self._probe(middle) < prefix:
                low = middle
            else:
                high = middle
        position, partial, previous, found = low, low > 0, None, []
        while position < self.size:
            data = self.archive.read(self.root + "cluster.idx", position, min(self.size, position + 250_000) - 1)[0]
            lines = data.split(b"\n")
            position += len(data) - len(lines[-1])
            for line in lines[partial:-1]:
                key, name, offset, length = line.decode("utf-8", "replace").split("\t")[:4]
                block = (name, int(offset), int(length))
                if key < prefix:
                    previous = block  # may hold the first matching lines
                    continue
                if previous:
                    found.append(previous)
                    previous = None
                if not key.startswith(prefix):
                    return found
                found.append(block)
            partial = False
        return found + ([previous] if previous else [])

    def lookup(self, prefix):
        for name, offset, length in self.blocks(prefix):
            data = self.archive.read(self.root + name, offset, offset + length - 1)[0]
            for line in zlib.decompress(data, 31).decode("utf-8", "replace").splitlines():
                if line.startswith(prefix):
                    _, timestamp, record = line.split(" ", 2)
                    yield {**json.loads(record), "timestamp": timestamp}


def slug(url):
    """Last path segment without .html, for example glamira-ring-gratia."""
    path = unquote(urlsplit(url).path).rstrip("/")
    return path.rsplit("/", 1)[-1].removesuffix(".html").lower() if path.endswith(".html") else None


def open_db(path):
    db = sqlite3.connect(path)
    db.execute("CREATE TABLE IF NOT EXISTS scanned (crawl, host, records, PRIMARY KEY (crawl, host))")
    db.execute("CREATE TABLE IF NOT EXISTS captures (crawl, host, slug, url, timestamp, filename, offset, length, "
               "PRIMARY KEY (filename, offset))")
    db.execute("CREATE TABLE IF NOT EXISTS tried (filename, offset, outcome, PRIMARY KEY (filename, offset))")
    db.execute(f"CREATE TABLE IF NOT EXISTS results ({', '.join(COLUMNS)}, PRIMARY KEY (product_id))")
    return db


def build_index(db, archive, hosts, crawls):
    done = set(db.execute("SELECT crawl, host FROM scanned"))
    for crawl in crawls:
        todo = [h for h in hosts if (crawl, h) not in done]
        if not todo:
            continue
        index = Index(archive, crawl)
        with ThreadPoolExecutor(4) as pool:
            for host, records in zip(todo, pool.map(lambda h, i=index: list(i.lookup(surt_prefix(h))), todo), strict=True):
                rows = [(crawl, host, slug(r["url"]), r["url"], r["timestamp"], r["filename"], int(r["offset"]),
                         int(r["length"])) for r in records
                        if r.get("status") == "200" and "html" in r.get("mime-detected", r.get("mime", "")) and slug(r["url"])]
                with db:
                    db.executemany("INSERT OR IGNORE INTO captures VALUES (?,?,?,?,?,?,?,?)", rows)
                    db.execute("INSERT INTO scanned VALUES (?,?,?)", (crawl, host, len(rows)))
        total = db.execute("SELECT count(*) FROM captures WHERE crawl = ?", (crawl,)).fetchone()[0]
        print(f"{crawl}: {total:,} archived .html pages", flush=True)


def _product_event(text):
    """Decode only the page's productDetail event. Other events can describe a visitor and are never read."""
    start = text.find('{"event":"productDetail"')
    if start < 0:
        return {}
    try:
        value = json.JSONDecoder().raw_decode(text, start)[0]
    except (ValueError, RecursionError):
        return {}
    return value if isinstance(value, dict) else {}


def _text(value):
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        return None
    return " ".join(unescape(str(value)).split()) or None


def _meta(html, name):
    tag = re.search(rf'<meta[^>]*(?:property|name)="{re.escape(name)}"[^>]*>', html)
    content = re.search(r'content="([^"]*)"', tag[0]) if tag else None
    return _text(content[1]) if content else None


def _breadcrumb(html):
    """Category path from the page's BreadcrumbList, without the home page and the product itself."""
    for script in re.findall(r"<script[^>]*ld\+json[^>]*>(.*?)</script>", html, re.S):
        if '"BreadcrumbList"' in script:
            names = re.findall(r'"name":\s*("(?:[^"\\]|\\.)*")', script)[1:-1]
            try:
                return _text("/".join(json.loads(n) for n in names))
            except ValueError:
                return None
    return None


def parse_archived(html):
    """Return (values, product ID stated by the page). The 2020 site put product facts in inline scripts."""
    detail = (_product_event(html).get("ecommerce") or {}).get("detail") or {}
    product = next(iter(detail.get("products") or []), {})
    pid = str(product.get("magento_id") or "")
    if ID_RE.fullmatch(pid):
        categories = product.get("category")
        first = (categories[0] if categories else None) if isinstance(categories, list) else categories
        currency = re.search(r'"priceCurrency":\s*"([A-Z]{3})"', html)
        brand = re.search(r'"brand":\s*\{\s*"@type":\s*"\w+",\s*"name":\s*"([^"]+)"', html)
        return {"name": _text(product.get("name")), "sku": _text(product.get("id")), "category": _text(first) or _breadcrumb(html),
                "image_url": _meta(html, "og:image"), "brand": _text(brand[1]) if brand else None,
                "price": _text(product.get("price")), "currency": currency[1] if currency else None}, pid
    values, ids = parse_product(html)
    if len(ids) != 1:
        return {}, None
    return {**{f: values.get(f) for f in FIELDS}, "image_url": _meta(html, "og:image")}, ids.pop()


def read_page(archive, filename, offset, length, limit=None):
    size = min(length, limit or length)
    data = archive.read(filename, offset, offset + size - 1)[0]
    raw = zlib.decompressobj(31).decompress(data)
    parts = raw.split(b"\r\n\r\n", 2)  # WARC headers, HTTP headers, body
    return parts[2].decode("utf-8", "replace") if len(parts) == 3 else ""


def fetch_capture(archive, capture):
    crawl, host, _, url, timestamp, filename, offset, length = capture
    values, pid = {}, None
    for limit in (HEAD_BYTES, None) if length > HEAD_BYTES else (None,):
        html = read_page(archive, filename, offset, length, limit)
        values, pid = parse_archived(html)
        if pid and all(values.get(f) for f in ("name", "sku", "category", "image_url", "currency")):
            break
    if not pid or not values.get("name"):
        return None
    language = re.search(r'<html[^>]*\blang="([A-Za-z-]+)"', html)
    captured = datetime.strptime(timestamp, "%Y%m%d%H%M%S").replace(tzinfo=timezone.utc)
    return {"product_id": pid, "status": "archived_page", **values,
            "missing_fields": ",".join(f for f in FIELDS if not values.get(f)) or None,
            "page_language": language[1].lower()[:2] if language else None, "source_url": url,
            "captured_at_utc": captured.isoformat(), "archive_crawl": crawl, "archive_file": filename,
            "archive_offset": offset, "collected_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds")}


def load_slugs(candidates):
    """Return ({slug: product IDs}, {product_id: URLs}) from the page URLs recorded in the events."""
    slugs, urls = defaultdict(set), defaultdict(list)
    with candidates.open(encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            name = slug(row["url"])
            if name and ID_RE.fullmatch(row["product_id"]):
                slugs[name].add(row["product_id"])
                urls[row["product_id"]].append(row["url"])
    return slugs, urls


def plan(db, slugs):
    """Return {product_id: captures}, English pages first, then nearest to the event period."""
    tried = set(db.execute("SELECT filename, offset FROM tried"))
    options = defaultdict(list)
    for capture in db.execute("SELECT * FROM captures"):
        if (capture[5], capture[6]) not in tried:
            for pid in slugs.get(capture[2], ()):
                options[pid].append(capture)

    def order(c):
        distance = abs(datetime.strptime(c[4], "%Y%m%d%H%M%S") - MIDPOINT)
        return c[1] not in ENGLISH, bool(urlsplit(c[3]).query), distance
    return {pid: sorted(captures, key=order) for pid, captures in options.items()}


def collect(db, archive, slugs, order, limit=None, workers=6, attempts=3, clock=time.monotonic, seconds=None):
    """Try up to `attempts` pages per product. Rows are saved under the ID the page itself states."""
    wanted = set(order)
    done = {r[0] for r in db.execute("SELECT product_id FROM results")}
    options = plan(db, slugs)
    todo = [p for p in order if p in options and p not in done][:limit]
    started, processed = clock(), 0

    def work(captures):
        out = []
        for capture in captures[:attempts]:
            try:
                row = fetch_capture(archive, capture)
            except (zlib.error, UnicodeError):
                row = None
            except urllib.error.HTTPError:
                row = None
            out.append((capture, row))
            if row and row["product_id"] in wanted:
                break
        return out

    with ThreadPoolExecutor(workers) as pool:
        for start in range(0, len(todo), 60):
            if seconds and clock() - started > seconds:
                break
            batch = [p for p in todo[start:start + 60] if p not in done]
            for pid, outcomes in zip(batch, pool.map(lambda p: work(options[p]), batch), strict=True):
                with db:  # commit per product
                    for capture, row in outcomes:
                        stated = row["product_id"] if row else None
                        outcome = "no_product_facts" if not row else "match" if stated == pid else "other_product"
                        db.execute("INSERT OR REPLACE INTO tried VALUES (?,?,?)", (capture[5], capture[6], outcome))
                        if row and stated in wanted and stated not in done:
                            db.execute(f"INSERT INTO results VALUES ({','.join('?' * len(COLUMNS))})",
                                       [row.get(c) for c in COLUMNS])
                            done.add(stated)
                processed += 1
            if start % 600 == 0:
                print(f"{processed:,}/{len(todo):,} products tried, {len(done):,} collected", flush=True)
    return {"planned_this_run": len(todo), "tried_this_run": processed}


def export(db, output, order, sold):
    rows = [dict(zip(COLUMNS, r, strict=True)) for r in db.execute("SELECT * FROM results ORDER BY product_id")]
    pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMA), output / "products_archive.parquet")
    with (output / "products_archive.csv").open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    dates = sorted(r["captured_at_utc"] for r in rows)
    return {"products_in_scope": len(order), "products_collected": len(rows),
            "sold_products_in_scope": len(sold), "sold_products_collected": sum(r["product_id"] in sold for r in rows),
            "field_coverage": {f: sum(bool(r[f]) for r in rows) for f in FIELDS},
            "page_language": dict(Counter(r["page_language"] or "unknown" for r in rows).most_common()),
            "archive_crawl": dict(Counter(r["archive_crawl"] for r in rows).most_common()),
            "captured_in_event_period": sum("2020-04-01" <= d < "2020-06-05" for d in dates),
            "first_capture": dates[0] if dates else None, "last_capture": dates[-1] if dates else None,
            "page_outcomes": dict(db.execute("SELECT outcome, count(*) FROM tried GROUP BY outcome"))}


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("step", choices=("index", "collect"))
    p.add_argument("--candidates", type=Path, required=True, help="url_candidates.csv from extract_candidates.py")
    p.add_argument("--dimension", type=Path, required=True, help="dim_product.parquet; sets scope and priority")
    p.add_argument("--output", type=Path, required=True, help="Reuse the same directory to resume")
    p.add_argument("--crawls", nargs="+", default=CRAWLS)
    p.add_argument("--limit", type=int, default=20, help="Products this run (default 20)")
    p.add_argument("--all", action="store_true", help="Collect everything; use only after a reviewed trial")
    a = p.parse_args()
    os.umask(0o077)
    output = a.output.expanduser()
    output.mkdir(parents=True, exist_ok=True)
    slugs, urls = load_slugs(a.candidates.expanduser())
    dimension = pq.read_table(a.dimension.expanduser(), columns=["product_id", "in_sales"]).to_pylist()
    order = list(prioritize({r["product_id"]: [] for r in dimension}, a.dimension.expanduser()))
    archive, stopped, run = Archive(), None, {}
    with closing(open_db(output / "checkpoint.sqlite")) as db:
        try:
            if a.step == "index":
                hosts = Counter(urlsplit(u).hostname for group in urls.values() for u in group)
                build_index(db, archive, [h for h, _ in hosts.most_common() if HOST_RE.fullmatch(h or "")], a.crawls)
            else:
                run = collect(db, archive, slugs, order, None if a.all else a.limit)
        except ArchiveUnavailable as exc:
            stopped = str(exc)
        summary = {"source": "Common Crawl", "stopped": stopped, **run,
                   **export(db, output, order, {r["product_id"] for r in dimension if r["in_sales"]}),
                   "requests_this_run": archive.requests, "bytes_this_run": archive.bytes,
                   "finished_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds")}
    (output / "archive_summary.json").write_text(json.dumps(summary, indent=2))
    print(json.dumps(summary, indent=2))
    return 3 if stopped else 0


if __name__ == "__main__":
    sys.exit(main())
