"""Product extraction, crawler and dimension tests. Synthetic data only; no network access."""
import csv
import json
import sqlite3

import bson
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import build_dim_product as dim
import crawl_products as crawl
import extract_candidates as extract
from crawl_products import Response

SHOP = "https://www.glamira.com"
ROBOTS = "User-agent: *\nDisallow: /*/*/*/\nDisallow: /private\nAllow: /private/ok$\n"


def page(pid="1", name="Ring Test", availability="InStock"):
    product = {"@type": "Product", "name": f"Gold {name}", "sku": f"{pid}_7", "mpn": "TEST",
               "inProductGroupWithID": pid, "category": "Rings", "brand": {"name": "Demo"},
               "additionalProperty": [{"name": "Collection", "value": "Halo"}],
               "offers": {"price": "10.50", "priceCurrency": "USD",
                          "availability": f"https://schema.org/{availability}"}}
    return (f'<title>{name}</title><meta property="og:type" content="product">'
            f'<meta property="og:title" content="{name}">'
            f'<script type="application/ld+json">{json.dumps({"@type": "ItemPage", "mainEntity": product})}</script>')


class FakeSite:
    """Serve scripted responses. A list is consumed one item per request."""
    def __init__(self, pages):
        self.pages = {f"{SHOP}/robots.txt": Response(200, ROBOTS), **pages}
        self.calls, self.sleeps, self.now = [], [], 0.0

    def get(self, url, timeout):
        self.calls.append(url)
        answer = self.pages.get(url, Response(404))
        if isinstance(answer, list):
            answer = answer.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds

    def crawler(self, **options):
        return crawl.Crawler(get=self.get, sleep=self.sleep, clock=lambda: self.now, **options)


# ---------- extraction ----------
@pytest.mark.parametrize("doc, expected", [
    ({"collection": "view_product_detail", "product_id": "10", "viewing_product_id": "20"}, ("10", "product_id")),
    ({"collection": "view_product_detail", "product_id": " ", "viewing_product_id": "20"},
     ("20", "viewing_product_id")),
    ({"collection": "product_view_all_recommend_clicked", "product_id": "10", "viewing_product_id": "20"},
     ("20", "viewing_product_id")),
    ({"collection": "view_product_detail", "product_id": "<bad>"}, (None, "product_id")),
])
def test_product_id_rule(doc, expected):
    assert extract.product_id(doc) == expected


@pytest.mark.parametrize("url, expected", [
    ("http://www.glamira.co.uk/ring-a.html?email=x@example.invalid#top", "https://www.glamira.co.uk/ring-a.html"),
    ("https://www.glamira.com/checkout/cart/configure/id/1/", None),
    ("https://test.glamira.de/ring-a.html", None),
    ("https://www.glamira.com.evil.example/ring-a.html", None),
    ("https://evilglamira.com/ring-a.html", None),
    (None, None),
])
def test_product_page_filter(url, expected):
    assert extract.product_page(url) == expected


def test_buffers_split_on_document_boundaries_and_reject_truncation():
    import io
    docs = [bson.encode({"n": i, "pad": "x" * i}) for i in range(50)]
    raw = b"".join(docs)
    parts = list(extract.buffers(io.BytesIO(raw), chunk=37))
    assert b"".join(parts) == raw and all(bson.decode_all(p) for p in parts)
    with pytest.raises(ValueError, match="Truncated"):
        list(extract.buffers(io.BytesIO(raw[:-1]), chunk=37))


def test_extract_end_to_end(tmp_path):
    url = f"{SHOP}/glamira-ring-demo.html"
    docs = [
        {"collection": "view_product_detail", "product_id": "1", "current_url": url + "?alloy=gold"},
        {"collection": "add_to_cart_action", "product_id": "1", "current_url": url},
        {"collection": "view_product_detail", "product_id": "1", "current_url": "https://www.glamira.de/ring-demo.html"},
        {"collection": "product_view_all_recommend_clicked", "viewing_product_id": "2",
         "current_url": "https://www.glamira.com/wrong.html", "referrer_url": f"{SHOP}/right.html"},
        {"collection": "view_home_page", "product_id": "99", "current_url": url},  # not a course event
    ]
    source = tmp_path / "summary.bson"
    source.write_bytes(b"".join(map(bson.encode, docs)))
    extract.run(source, tmp_path / "out", workers=1, max_urls=5)
    products = {r["product_id"]: r for r in csv.DictReader((tmp_path / "out/products.csv").open())}
    assert set(products) == {"1", "2"}  # deduplicated
    assert products["1"]["source_events"] == "3" and products["1"]["url_slug_2020"] == "glamira-ring-demo"
    assert products["2"]["url_slug_any_store"] == "right"
    urls = crawl.load_candidates(tmp_path / "out/url_candidates.csv")
    assert urls == {"1": [url, "https://www.glamira.de/ring-demo.html"], "2": [f"{SHOP}/right.html"]}
    with pytest.raises(FileExistsError):
        extract.run(source, tmp_path / "out", workers=1, max_urls=5)


# ---------- robots and parsing ----------
@pytest.mark.parametrize("path, allowed", [
    ("/glamira-ring.html", True), ("/catalog/product/view/id/97845", False),
    ("/private/x", False), ("/private/ok", True), ("/private/ok/more", False),
])
def test_robots_wildcards(path, allowed):
    assert crawl.Robots(ROBOTS).allowed(SHOP + path) is allowed


def test_robots_uses_own_group_and_crawl_delay():
    text = f"User-agent: *\nDisallow: /\n\nUser-agent: {crawl.AGENT}\nCrawl-delay: 7\nDisallow: /x\n"
    robots = crawl.Robots(text)
    assert robots.allowed(SHOP + "/a") and not robots.allowed(SHOP + "/x") and robots.delay == 7


def test_parse_product_reads_structured_data_only():
    values, ids = crawl.parse_product(page("7"))
    assert ids == {"7"}
    assert values["name"] == "Ring Test" and values["price"] == "10.50" and values["currency"] == "USD"
    assert values["collection"] == "Halo" and values["availability"] == "InStock" and values["price_from"] is None
    assert crawl.parse_product("<title>Rings</title><script type='application/ld+json'>{broken</script>")[0]["name"] is None


# ---------- crawler behaviour ----------
def test_falls_back_to_next_url_and_keeps_one_active_product():
    a, b, c = (f"{SHOP}/{x}.html" for x in "abc")
    site = FakeSite({a: Response(404), b: Response(200, page("1")), c: Response(200, page("1"))})
    row = site.crawler().product("1", [a, b, c])
    assert row["status"] == "success" and row["source_url"] == b and c not in site.calls


@pytest.mark.parametrize("response, status", [
    (Response(404), "not_found"),
    (Response(200, page("2")), "id_mismatch"),
    (Response(200, "<title>Category</title>"), "missing_data"),
    (Response(200, '<meta property="og:type" content="product"><meta property="og:title" content="X">'),
     "unverified_id"),
])
def test_failed_products_carry_no_values(response, status):
    row = FakeSite({f"{SHOP}/a.html": response}).crawler().product("1", [f"{SHOP}/a.html"])
    assert row["status"] == status and not any(row[f] for f in crawl.VALUE_FIELDS)


def test_disallowed_and_off_site_urls_are_never_requested():
    blocked = crawl.TEMPLATE.format("1")
    site = FakeSite({f"{SHOP}/a.html": Response(302, headers={"location": "https://example.invalid/x.html"})})
    row = site.crawler().product("1", [blocked, f"{SHOP}/a.html"])
    assert row["status"] == "not_found"
    assert site.calls == [f"{SHOP}/robots.txt", f"{SHOP}/a.html"]


def test_retry_uses_exponential_backoff_and_retry_after(monkeypatch):
    monkeypatch.setattr(crawl.random, "uniform", lambda *_: 0.0)
    url = f"{SHOP}/a.html"
    site = FakeSite({url: [TimeoutError(), Response(503), Response(429, headers={"retry-after": "30"}),
                           Response(200, page("1"))]})
    row = site.crawler(delay=1).product("1", [url])
    assert row["status"] == "success" and row["requests"] == 5  # robots + 4 attempts
    assert [s for s in site.sleeps if s > 1] == [2, 4, 30]


def test_minimum_delay_between_requests():
    site = FakeSite({f"{SHOP}/a.html": Response(200, page("1"))})
    site.crawler(delay=3).product("1", [f"{SHOP}/a.html"])
    assert site.sleeps == [3.0]


@pytest.mark.parametrize("response", [
    Response(403, "Access Denied"),
    Response(200, '<meta http-equiv="refresh" content="5; URL=\'/a.html?bm-verify=token\'">'),
    Response(200, "<title>Attention Required! CAPTCHA</title>"),
])
def test_access_denied_stops_the_run_without_recording_the_product(tmp_path, response):
    urls = {str(i): [f"{SHOP}/{i}.html"] for i in range(1, 4)}
    site = FakeSite({f"{SHOP}/1.html": Response(200, page("1")), f"{SHOP}/2.html": response})
    summary = crawl.crawl(urls, tmp_path, site.crawler())
    assert summary["outcome"] == "stopped_access_denied" and summary["status_totals"] == {"success": 1}
    assert f"{SHOP}/3.html" not in site.calls and site.calls.count(f"{SHOP}/2.html") == 1


def test_persistent_rate_limit_stops_the_run(tmp_path):
    site = FakeSite({f"{SHOP}/1.html": Response(429)})
    assert crawl.crawl({"1": [f"{SHOP}/1.html"]}, tmp_path, site.crawler(retries=1))["blocked_reason"]


def test_checkpoint_resumes_and_retries_only_errors(tmp_path):
    urls = {str(i): [f"{SHOP}/{i}.html"] for i in range(1, 4)}
    first = FakeSite({f"{SHOP}/1.html": Response(200, page("1")), f"{SHOP}/2.html": Response(503)})
    assert crawl.crawl(urls, tmp_path, first.crawler(retries=0), limit=2)["status_totals"] == {"success": 1, "error": 1}
    second = FakeSite({f"{SHOP}/{i}.html": Response(200, page(str(i))) for i in (1, 2, 3)})
    summary = crawl.crawl(urls, tmp_path, second.crawler())
    assert summary["already_final"] == 1 and summary["status_totals"] == {"success": 3}
    assert f"{SHOP}/1.html" not in second.calls
    table = pq.read_table(tmp_path / "products_crawled.parquet")
    assert table.num_rows == 3 and table.schema.equals(crawl.SCHEMA)
    with sqlite3.connect(tmp_path / "checkpoint.sqlite") as db:
        assert db.execute("SELECT COUNT(*), COUNT(DISTINCT product_id) FROM results").fetchone() == (3, 3)


# ---------- product dimension ----------
def _lines(products):
    return pa.table({"event_id": [f"e{i}" for i in range(len(products))], "line_number": [1] * len(products),
                     "product_id": pa.array(products, pa.string())})


def test_priority_puts_sold_products_first_and_keeps_every_candidate(tmp_path):
    pq.write_table(pa.table({"product_id": ["1", "2", "3"], "in_sales": [False, True, True],
                             "source_events": [900, 5, 50]}), tmp_path / "dim.parquet")
    products = {p: [f"{SHOP}/{p}.html"] for p in ("1", "2", "3", "4")}
    ordered = crawl.prioritize(products, tmp_path / "dim.parquet")
    assert list(ordered) == ["3", "2", "1", "4"]
    assert ordered == products


def test_dimension_keeps_grain_sales_rows_and_provenance():
    ids = {"1", "2", "3"}
    urls = [{"product_id": "1", "source_events": "5", "url_slug_2020": "glamira-ring-a", "url_slug_share": "1.0"},
            {"product_id": "2", "source_events": "5", "url_slug_2020": "glamira-ring-b", "url_slug_share": "0.3"}]
    pages = [{"product_id": "1", "status": "success", "name": "Ring A", "final_url": "u", "collected_at_utc": "t"},
             {"product_id": "3", "status": "id_mismatch", "name": "Wrong product"}]
    table = dim.build(ids, {"1"}, urls, pages)
    rows = {r["product_id"]: r for r in table.to_pylist()}
    assert rows["1"]["enrichment_level"] == "website" and rows["1"]["url_category_2020"] == "ring"
    assert rows["2"]["url_slug_2020"] is None  # ambiguous URL evidence is not used
    assert rows["3"]["current_name"] is None and rows["3"]["crawl_status"] == "id_mismatch"
    lines = _lines(["1", "1", "3", None])
    assert sum(dim.verify(table, ids, lines).values()) == 4


@pytest.mark.parametrize("row, expected", [
    ({"url_slug_2020": "ring-a", "url_slug_share": "0.9", "url_slug_any_store": "x-b", "url_slug_any_store_share": "1"},
     ("ring-a", 0.9, "english_store")),
    ({"url_slug_2020": "", "url_slug_share": "", "url_slug_any_store": "shipping-label-fee",
      "url_slug_any_store_share": "1.0"}, ("shipping-label-fee", 1.0, "other_store")),
    ({"url_slug_any_store": "ring-c", "url_slug_any_store_share": "0.4"}, (None, None, None)),  # ambiguous
    ({"url_slug_any_store": "-8809", "url_slug_any_store_share": "1.0"}, (None, None, None)),  # not a name
    ({}, (None, None, None)),
])
def test_page_name_prefers_english_and_rejects_weak_evidence(row, expected):
    assert dim.page_name(row) == expected


def test_dimension_rejects_duplicates_and_changed_keys():
    with pytest.raises(ValueError, match="duplicate"):
        dim.build({"1"}, set(), [{"product_id": "1"}, {"product_id": "1"}], [])
    table = dim.build({"1"}, set(), [], [])
    with pytest.raises(ValueError, match="unique"):
        dim.verify(pa.concat_tables([table, table]), {"1"}, _lines(["1"]))
    with pytest.raises(ValueError, match="differ"):
        dim.verify(table, {"1", "2"}, _lines(["1"]))


@pytest.mark.parametrize("slug, expected", [
    ("glamira-ring-viktor", "ring"), ("glamira-earrings-a", "earring"),
    ("ring-and-pendant-set", None), ("sharp-elegance-6-mm", None), (None, None),
])
def test_category_is_not_guessed(slug, expected):
    assert dim.category(slug) == expected
