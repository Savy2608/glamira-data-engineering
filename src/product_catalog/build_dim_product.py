#!/usr/bin/env python3
"""Build dim_product v2: exactly one row per v1 product_id, enriched without changing v1.

Three kinds of attributes are kept apart by name:
  *_2020     derived from product-page URLs recorded in the April-June 2020 events
  archived_* read from public web-archive copies of the product page, dated by archived_captured_at_utc
  current_*  read from the live website by crawl_products.py, dated by current_collected_at_utc
"""
from __future__ import annotations

import argparse
import csv
import json
import os
from collections import Counter
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq

CATEGORIES = {
    "ring": "ring", "rings": "ring", "earring": "earring", "earrings": "earring", "pendant": "pendant",
    "pendants": "pendant", "necklace": "necklace", "necklaces": "necklace", "bracelet": "bracelet",
    "bracelets": "bracelet", "bangle": "bracelet", "cufflink": "cufflink", "cufflinks": "cufflink",
    "brooch": "brooch", "anklet": "anklet", "chain": "chain", "watch": "watch",
}
MIN_SLUG_SHARE = 0.5
CURRENT = ("name", "model", "sku", "brand", "category", "collection", "material",
           "price", "price_from", "currency", "availability")
ARCHIVED = {"name": "name", "sku": "sku", "category": "category", "image_url": "image_url", "brand": "brand",
            "price": "price", "currency": "currency", "language": "page_language", "source_url": "source_url",
            "captured_at_utc": "captured_at_utc", "crawl": "archive_crawl"}
SCHEMA = pa.schema([
    pa.field("product_id", pa.string(), nullable=False), ("in_sales", pa.bool_()), ("source_events", pa.int64()),
    ("url_slug_2020", pa.string()), ("url_slug_share", pa.float64()),
    ("url_slug_source", pa.string()), ("url_category_2020", pa.string()),
    *[("archived_" + c, pa.string()) for c in ARCHIVED],
    ("crawl_status", pa.string()), *[("current_" + c, pa.string()) for c in CURRENT],
    ("current_source_url", pa.string()), ("current_collected_at_utc", pa.string()),
    ("enrichment_level", pa.string()),
])


def category(slug):
    """Return a category only when the slug names exactly one product type."""
    words = slug.replace("_", "-").split("-") if slug else []
    found = {CATEGORIES[w] for w in words if w in CATEGORIES}
    return found.pop() if len(found) == 1 else None


def page_name(row):
    """Return (slug, share, source). Other stores are used only when no English page name is reliable."""
    for column, source in (("url_slug_2020", "english_store"), ("url_slug_any_store", "other_store")):
        slug = row.get(column) or ""
        share = float(row.get(column.replace("_2020", "") + "_share") or 0)
        if share >= MIN_SLUG_SHARE and any(c.isalpha() for c in slug):
            return slug, share, source
    return None, None, None


def read_v1(cloud):
    """Return the v1 dimension keys and the checkout lines that become fact_sales."""
    ids = set()
    for table in ("events", "cart_items"):
        for batch in ds.dataset(cloud / table, format="parquet").to_batches(columns=["product_id"]):
            ids.update(pc.unique(batch.column(0)).to_pylist())
    ids.discard(None)
    lines = ds.dataset(cloud / "cart_items", format="parquet").to_table(
        columns=["event_id", "line_number", "product_id"],
        filter=ds.field("event_type") == "checkout_success")
    return ids, lines


def build(ids, sales_ids, products, crawled, archived=()):
    """Left join every enrichment source onto the v1 keys."""
    for label, rows in (("products", products), ("crawl", crawled), ("archive", archived)):
        if len({r["product_id"] for r in rows}) != len(rows):
            raise ValueError(f"{label}: duplicate product_id")
    urls = {r["product_id"]: r for r in products}
    pages = {r["product_id"]: r for r in crawled}
    copies = {r["product_id"]: r for r in archived}
    result = []
    for pid in sorted(ids):
        u, c, w = urls.get(pid, {}), pages.get(pid, {}), copies.get(pid, {})
        slug, share, source = page_name(u)
        live = c.get("status") == "success"
        result.append({
            "product_id": pid, "in_sales": pid in sales_ids, "source_events": int(u.get("source_events") or 0),
            "url_slug_2020": slug, "url_slug_share": share, "url_slug_source": source,
            "url_category_2020": category(slug),
            **{"archived_" + k: w.get(source_field) or None for k, source_field in ARCHIVED.items()},
            "crawl_status": c.get("status") or "not_collected",
            **{"current_" + k: (c.get(k) or None) if live else None for k in CURRENT},
            "current_source_url": c.get("final_url") if live else None,
            "current_collected_at_utc": c.get("collected_at_utc") if live else None,
            "enrichment_level": "website" if live else "web_archive" if w else "historical_url" if slug else "id_only",
        })
    return pa.Table.from_pylist(result, schema=SCHEMA)


def verify(dim, ids, lines):
    """Raise unless the grain is one row per v1 key and a join preserves every sales line."""
    keys = dim["product_id"].to_pylist()
    if None in keys or len(set(keys)) != len(keys):
        raise ValueError("product_id must be non-null and unique")
    if set(keys) != ids:
        raise ValueError("Dimension keys differ from v1")
    joined = lines.join(dim.select(["product_id", "enrichment_level"]), "product_id", join_type="left outer")
    if joined.num_rows != lines.num_rows:
        raise ValueError(f"Join changed sales rows: {lines.num_rows} -> {joined.num_rows}")
    grain = joined.group_by(["event_id", "line_number"]).aggregate([])
    if grain.num_rows != lines.num_rows:
        raise ValueError("Sales grain is not unique after the join")
    return Counter(joined["enrichment_level"].to_pylist())


def run(cloud, extract, crawl, output, archive=None):
    if not json.loads((extract / "extract_summary.json").read_text()).get("complete"):
        raise ValueError("Extraction is incomplete")
    output.mkdir(parents=True, exist_ok=False)
    ids, lines = read_v1(cloud)
    with (extract / "products.csv").open(encoding="utf-8", newline="") as f:
        products = list(csv.DictReader(f))
    crawled = pq.read_table(crawl / "products_crawled.parquet").to_pylist() if crawl else []
    archived = pq.read_table(archive / "products_archive.parquet").to_pylist() if archive else []
    sales_ids = set(lines["product_id"].to_pylist()) - {None}
    dim = build(ids, sales_ids, products, crawled, archived)
    line_levels = verify(dim, ids, lines)
    pq.write_table(dim, output / "dim_product.parquet")
    summary = {
        "complete": True, "dim_product_rows": dim.num_rows,
        "products_in_course_events": len(products),
        "products_only_in_other_events": len(ids - {r["product_id"] for r in products}),
        "distinct_products_in_sales": len(sales_ids),
        "sales_lines_before_join": lines.num_rows, "sales_lines_after_join": sum(line_levels.values()),
        "sales_lines_by_enrichment": {str(k): v for k, v in line_levels.items()},
        "products_by_enrichment": dict(Counter(dim["enrichment_level"].to_pylist())),
        "products_by_slug_source": {str(k): v for k, v in Counter(dim["url_slug_source"].to_pylist()).items()},
        "products_by_crawl_status": dict(Counter(dim["crawl_status"].to_pylist())),
        "products_by_url_category_2020": {str(k): v for k, v in
                                          Counter(dim["url_category_2020"].to_pylist()).most_common()},
        "null_counts": {n: dim[n].null_count for n in dim.schema.names},
    }
    (output / "dim_product_summary.json").write_text(json.dumps(summary, indent=2))
    return summary


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--cloud-ready", type=Path, required=True, help="Existing v1 glamira_cloud_ready directory")
    p.add_argument("--extract", type=Path, required=True)
    p.add_argument("--crawl", type=Path, help="Optional crawl output directory")
    p.add_argument("--archive", type=Path, help="Optional collect_archive.py output directory")
    p.add_argument("--output", type=Path, required=True, help="New directory")
    a = p.parse_args()
    os.umask(0o077)
    print(json.dumps(run(*(x.expanduser() if x else None for x in (a.cloud_ready, a.extract, a.crawl, a.output, a.archive))),
                     indent=2))


if __name__ == "__main__":
    main()
