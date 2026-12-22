#!/usr/bin/env python3
"""Polite, resumable crawler for public Glamira product pages.

Obeys robots.txt, identifies itself honestly, sends one request at a time, and stops the whole run
when the site denies access or shows a challenge. It never works around a block. A failed product
is recorded with its status and no product values.
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import random
import re
import sqlite3
import sys
import time
import urllib.error
import urllib.request
from collections import Counter
from contextlib import closing
from dataclasses import dataclass, field
from datetime import datetime, timezone
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import quote, urljoin, urlsplit

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent))
from extract_candidates import HOST_RE, ID_RE  # noqa: E402

AGENT = "glamira-course-project"
USER_AGENT = f"{AGENT}/1.0 (educational product metadata crawler; low rate)"
TEMPLATE = "https://www.glamira.com/catalog/product/view/id/{}"
MAX_BYTES = 5 * 1024 * 1024
# "error" is retried on the next run; every other status is final for that product.
FINAL = ("success", "inactive", "not_found", "id_mismatch", "unverified_id", "missing_data", "robots_disallowed")
# sku, material and price describe the default configuration shown on the page; price_from is the
# starting price. Glamira products are configurable, so neither is a single fixed price.
VALUE_FIELDS = ("name", "model", "sku", "brand", "category", "collection", "material",
                "price", "price_from", "currency", "availability")
SCHEMA = pa.schema([("product_id", pa.string()), ("status", pa.string()), ("http_status", pa.int32()),
                    ("source_url", pa.string()), ("final_url", pa.string()), ("collected_at_utc", pa.string()),
                    *[(f, pa.string()) for f in VALUE_FIELDS], ("missing_fields", pa.string()),
                    ("requests", pa.int32()), ("error", pa.string())])


class SiteBlocked(RuntimeError):
    """The site refused access. Stop the run; do not retry or switch identity."""


class TransientError(RuntimeError):
    pass


@dataclass
class Response:
    status: int
    body: str = ""
    headers: dict = field(default_factory=dict)


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None  # redirects are followed by the crawler, after a robots check


def http_get(url, timeout):
    request = urllib.request.Request(quote(url, safe=":/%?=&'~!$()*+,;@"), headers={
        "User-Agent": USER_AGENT, "Accept": "text/html,text/plain;q=0.9", "Accept-Language": "en"})
    try:
        with urllib.request.build_opener(NoRedirect).open(request, timeout=timeout) as r:
            body, status, headers = r.read(MAX_BYTES), r.status, r.headers
    except urllib.error.HTTPError as exc:
        with exc:
            body, status, headers = exc.read(MAX_BYTES), exc.code, exc.headers
    charset = headers.get_content_charset() or "utf-8"
    try:
        text = body.decode(charset, "replace")
    except LookupError:
        text = body.decode("utf-8", "replace")
    return Response(status, text, {k.lower(): v for k, v in headers.items()})


class Robots:
    """RFC 9309 matching, including * and $, which urllib.robotparser does not support."""
    def __init__(self, text, agent=AGENT):
        groups, agents, rules, in_rules = [], None, None, True
        for line in text.splitlines():
            key, sep, value = line.split("#", 1)[0].partition(":")
            key, value = key.strip().lower(), value.strip()
            if not sep:
                continue
            if key == "user-agent":
                if in_rules:
                    agents, rules, in_rules = [], [], False
                    groups.append((agents, rules))
                agents.append(value.lower())
            elif key in ("allow", "disallow", "crawl-delay") and rules is not None:
                in_rules = True
                rules.append((key, value))
        named = [r for a, r in groups if agent.lower() in a]
        chosen = named or [r for a, r in groups if "*" in a]
        merged = [x for r in chosen for x in r]
        self.rules = [(k == "allow", v, self._regex(v)) for k, v in merged if k != "crawl-delay" and v]
        delays = [float(v) for k, v in merged if k == "crawl-delay" and re.fullmatch(r"\d+(\.\d+)?", v)]
        self.delay = max(delays, default=0.0)

    @staticmethod
    def _regex(pattern):
        end = pattern.endswith("$")
        body = ".*".join(re.escape(p) for p in pattern.removesuffix("$").split("*"))
        return re.compile(body + ("$" if end else ""))

    def allowed(self, url):
        parts = urlsplit(url)
        path = (parts.path or "/") + (f"?{parts.query}" if parts.query else "")
        hits = [(len(pattern), allow) for allow, pattern, rx in self.rules if rx.match(path)]
        return max(hits)[1] if hits else True  # longest rule wins; Allow wins a tie


class PageParser(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.json_ld, self.meta, self.ids = [], {}, set()
        self.canonical, self.title = None, ""
        self._script = self._title = False

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        if tag == "script" and (a.get("type") or "").lower() == "application/ld+json":
            self._script = True
            self.json_ld.append("")
        elif tag == "title":
            self._title = True
        elif tag == "meta" and a.get("content"):
            self.meta.setdefault((a.get("property") or a.get("name") or a.get("itemprop") or "").lower(), a["content"])
        elif tag == "link" and (a.get("rel") or "").lower() == "canonical":
            self.canonical = a.get("href")
        # Standard Magento 2 add-to-cart form field: the ID of the product being viewed.
        elif tag == "input" and a.get("name") == "product" and ID_RE.fullmatch(a.get("value") or ""):
            self.ids.add(a["value"])

    def handle_endtag(self, tag):
        self._script = self._script and tag != "script"
        self._title = self._title and tag != "title"

    def handle_data(self, data):
        if self._script:
            self.json_ld[-1] += data
        elif self._title:
            self.title += data


def _scalar(value):
    if isinstance(value, dict):
        value = value.get("name")
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        return None
    return " ".join(str(value).split()) or None


def _products(node):
    if isinstance(node, list):
        for item in node:
            yield from _products(item)
    elif isinstance(node, dict):
        kind = node.get("@type")
        if "Product" in (kind if isinstance(kind, list) else [kind]):
            yield node
        for key in ("@graph", "mainEntity"):
            yield from _products(node.get(key))


def parse_product(html):
    """Read structured product data only. Return (values, product IDs stated by the page)."""
    page = PageParser()
    page.feed(html)
    product = {}
    for text in page.json_ld:
        try:
            product = next(_products(json.loads(text)), None) or product
        except (ValueError, RecursionError):
            continue
        if product:
            break
    offers = product.get("offers")
    offer = next((o for o in (offers if isinstance(offers, list) else [offers]) if isinstance(o, dict)), {})
    is_product = bool(product) or page.meta.get("og:type") in ("product", "og:product")
    extra = product.get("additionalProperty")
    collection = next((x.get("value") for x in (extra if isinstance(extra, list) else [])
                       if isinstance(x, dict) and x.get("name") == "Collection"), None)
    values = {
        # og:title names the product; the JSON-LD name also includes the default metal and stone.
        "name": (_scalar(page.meta.get("og:title")) if is_product else None) or _scalar(product.get("name")),
        "model": _scalar(product.get("mpn")), "sku": _scalar(product.get("sku")), "brand": _scalar(product.get("brand")),
        "category": _scalar(product.get("category")), "collection": _scalar(collection),
        "material": _scalar(product.get("material")),
        "price": _scalar(offer.get("price")), "price_from": _scalar(page.meta.get("product:price:amount")),
        "currency": _scalar(offer.get("priceCurrency")) or _scalar(page.meta.get("product:price:currency")),
        "availability": (_scalar(offer.get("availability")) or "").rsplit("/", 1)[-1] or None,
    }
    ids = set(page.ids)
    for key in ("productID", "inProductGroupWithID"):
        if ID_RE.fullmatch(str(product.get(key) or "")):
            ids.add(str(product[key]))
    return values, ids


def looks_blocked(response):
    if response.status in (401, 403, 407, 451):
        return True
    if re.search(r"bm-verify=|/_sec/cp_challenge|cf-chl-|g-recaptcha-response.{0,200}verify", response.body[:20_000]):
        return True  # bot-management challenge served with HTTP 200
    title = re.search(r"<title[^>]*>(.*?)</title>", response.body[:20_000], re.I | re.S)
    return bool(title and re.search(r"access denied|captcha|just a moment|are you a robot|attention required",
                                    title[1], re.I))


class Crawler:
    def __init__(self, get=http_get, sleep=time.sleep, clock=time.monotonic, delay=3.0, timeout=20, retries=3):
        self.get, self.sleep, self.clock = get, sleep, clock
        self.delay, self.timeout, self.retries = delay, timeout, retries
        self.robots, self.last, self.requests = {}, None, 0

    def request(self, url, delay=0.0):
        """Rate-limited GET. Retries timeouts, 429 and 5xx with exponential backoff and jitter."""
        for attempt in range(self.retries + 1):
            if self.last is not None:
                self.sleep(max(0.0, self.last + max(self.delay, delay) - self.clock()))
            self.last = self.clock()
            self.requests += 1
            retry_after = 0.0
            try:
                response = self.get(url, self.timeout)
            except (OSError, urllib.error.URLError) as exc:
                problem = f"{type(exc).__name__}"
            else:
                if looks_blocked(response):
                    raise SiteBlocked(f"Access denied or challenge (HTTP {response.status}) from {urlsplit(url).hostname}")
                if response.status != 429 and response.status < 500:
                    return response
                problem = f"HTTP {response.status}"
                value = response.headers.get("retry-after", "")
                retry_after = float(value) if value.isdigit() else 0.0
                if retry_after > 600:
                    raise SiteBlocked(f"{problem} with Retry-After {value}s")
            if attempt < self.retries:
                self.sleep(max(retry_after, 2 ** (attempt + 1) + random.uniform(0, 1)))
        if problem == "HTTP 429":
            raise SiteBlocked("Rate limit persists after backoff")
        raise TransientError(problem)

    def rules(self, url):
        host = urlsplit(url).hostname
        if host not in self.robots:
            response = self.request(f"https://{host}/robots.txt")
            if response.status == 200:
                self.robots[host] = Robots(response.body)
            elif 400 <= response.status < 500:
                self.robots[host] = Robots("")  # RFC 9309: no robots file means no restrictions
            else:
                raise TransientError(f"robots.txt HTTP {response.status}")
        return self.robots[host]

    def fetch(self, url):
        """Follow up to five redirects, checking host and robots rules at every hop."""
        for _ in range(6):
            if not HOST_RE.fullmatch(urlsplit(url).hostname or "") or urlsplit(url).scheme != "https":
                return url, None, "off_site"
            rules = self.rules(url)
            if not rules.allowed(url):
                return url, None, "robots_disallowed"
            response = self.request(url, rules.delay)
            if response.status not in (301, 302, 303, 307, 308):
                return url, response, None
            url = urljoin(url, response.headers.get("location", ""))
        return url, None, "too_many_redirects"

    def product(self, pid, urls):
        """Try candidate URLs in order and keep the first active page that states this product ID."""
        start, seen, best = self.requests, [], None
        rank = {s: i for i, s in enumerate(("inactive", "unverified_id", "id_mismatch", "missing_data",
                                            "not_found", "robots_disallowed"))}
        errors = []
        for url in urls:
            row = {"product_id": pid, "source_url": url, "final_url": None, "http_status": None, "error": None}
            values = {}
            try:
                row["final_url"], response, reason = self.fetch(url)
            except TransientError as exc:
                errors.append({**row, "status": "error", "error": str(exc)})
                continue
            if response is None:
                row["status"] = "robots_disallowed" if reason == "robots_disallowed" else "not_found"
                row["error"] = reason
            else:
                row["http_status"] = response.status
                if response.status != 200:
                    row["status"], row["error"] = "not_found", f"HTTP {response.status}"
                else:
                    values, ids = parse_product(response.body)
                    if not values["name"]:
                        row["status"] = "missing_data"
                    elif not ids:
                        row["status"] = "unverified_id"
                    elif pid not in ids:
                        row["status"] = "id_mismatch"
                    else:
                        row["status"] = "inactive" if values["availability"] == "Discontinued" else "success"
            # Values from a page that is not proven to be this product are not kept.
            keep = values if row["status"] in ("success", "inactive") else {}
            row.update({f: keep.get(f) for f in VALUE_FIELDS})
            row["missing_fields"] = ",".join(f for f in VALUE_FIELDS if keep and not keep.get(f)) or None
            if row["status"] == "success":
                best = row
                break
            seen.append(row)
        if best is None:
            # An unresolved transient error could hide an active page, so it stays retryable.
            best = errors[0] if errors else min(seen, key=lambda r: rank[r["status"]])
        best["requests"] = self.requests - start
        best["collected_at_utc"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
        return best


COLUMNS = SCHEMA.names


def open_checkpoint(path):
    db = sqlite3.connect(path)
    db.execute(f"CREATE TABLE IF NOT EXISTS results ({', '.join(COLUMNS)}, PRIMARY KEY (product_id))")
    return db


def save(db, row):
    with db:  # commit after every product so an interrupted run loses at most one
        db.execute(f"INSERT OR REPLACE INTO results VALUES ({','.join('?' * len(COLUMNS))})",
                   [row.get(c) for c in COLUMNS])


def load_candidates(path, template=False):
    """Return {product_id: [urls]}, deduplicated and in rank order."""
    products = {}
    with path.open(encoding="utf-8", newline="") as f:
        for row in sorted(csv.DictReader(f), key=lambda r: int(r["rank"])):
            if ID_RE.fullmatch(row["product_id"]):
                urls = products.setdefault(row["product_id"], [])
                if row["url"] not in urls:
                    urls.append(row["url"])
    if template:
        for pid, urls in products.items():
            urls.append(TEMPLATE.format(pid))
    return products


def prioritize(products, dimension):
    """Sold products first, then by 2020 event volume, so an early stop still covers what matters most."""
    rows = pq.read_table(dimension, columns=["product_id", "in_sales", "source_events"]).to_pylist()
    rank = {r["product_id"]: (not r["in_sales"], -r["source_events"]) for r in rows}
    return {pid: products[pid] for pid in sorted(products, key=lambda x: (rank.get(x, (True, 0)), x))}


def export(db, output):
    rows = [dict(zip(COLUMNS, r, strict=True)) for r in db.execute("SELECT * FROM results ORDER BY product_id")]
    pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMA), output / "products_crawled.parquet")
    with (output / "products_crawled.csv").open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    return Counter(r["status"] for r in rows)


def crawl(products, output, crawler, limit=None):
    output.mkdir(parents=True, exist_ok=True)
    blocked = None
    with closing(open_checkpoint(output / "checkpoint.sqlite")) as db:
        done = {r[0] for r in db.execute(
            f"SELECT product_id FROM results WHERE status IN ({','.join('?' * len(FINAL))})", FINAL)}
        todo = [p for p in products if p not in done][:limit]
        attempted = 0
        for pid in todo:
            try:
                row = crawler.product(pid, products[pid])
            except SiteBlocked as exc:
                blocked = str(exc)  # says nothing about this product, so no product row is written
                break
            save(db, row)
            attempted += 1
            if attempted % 100 == 0:
                print(f"{attempted:,}/{len(todo):,} products", flush=True)
        statuses = export(db, output)
    summary = {
        "outcome": "stopped_access_denied" if blocked else "finished", "blocked_reason": blocked,
        "candidate_products": len(products), "already_final": len(done), "planned_this_run": len(todo),
        "recorded_this_run": attempted, "requests_this_run": crawler.requests,
        "status_totals": dict(statuses), "user_agent": USER_AGENT, "delay_seconds": crawler.delay,
        "finished_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
    (output / "crawl_summary.json").write_text(json.dumps(summary, indent=2))
    return summary


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--candidates", type=Path, required=True, help="url_candidates.csv from extract_candidates.py")
    p.add_argument("--output", type=Path, required=True, help="Reuse the same directory to resume")
    p.add_argument("--limit", type=int, default=20, help="Products this run (default 20)")
    p.add_argument("--all", action="store_true", help="Crawl everything; use only after a reviewed trial")
    p.add_argument("--delay", type=float, default=3.0, help="Minimum seconds between requests (at least 1)")
    p.add_argument("--priority", type=Path, help="dim_product.parquet; crawl sold products first")
    p.add_argument("--template-url", action="store_true",
                   help="Also try /catalog/product/view/id/ID last; robots.txt may disallow it")
    a = p.parse_args()
    if a.delay < 1 or a.limit < 1:
        p.error("--delay must be at least 1 second and --limit positive")
    os.umask(0o077)
    products = load_candidates(a.candidates.expanduser(), a.template_url)
    if a.priority:
        products = prioritize(products, a.priority.expanduser())
    summary = crawl(products, a.output.expanduser(), Crawler(delay=a.delay), None if a.all else a.limit)
    print(json.dumps(summary, indent=2))
    return 3 if summary["blocked_reason"] else 0


if __name__ == "__main__":
    sys.exit(main())
