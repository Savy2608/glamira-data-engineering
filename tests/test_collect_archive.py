"""Archive collector: parsing, privacy, index lookup, retry, resume and dimension join. No network."""
import http.client
import io
import json
import sys
import urllib.error
import zlib
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src/product_catalog"))
import build_dim_product as dim
import collect_archive as arc

VISITOR = """<script>var toPushToDatalayer = ({"event":"identify","ecommerce":{"customer":
{"firstname":"Test","email":"visitor@example.test"}}});</script>"""


def page(pid="101", name="Ring Nova", visitor=VISITOR):
    event = {"event": "productDetail", "ecommerce": {"detail": {"products": [
        {"name": name, "id": "NOVA-1", "price": 205, "category": ["Rings\\/Gold", "Sale"], "magento_id": pid}]},
        "impressions": [{"name": "Other", "magento_id": "999"}]}}
    body = json.dumps(event, separators=(",", ":"))
    return f"""<html lang="en"><head><meta property="og:image" content="https://img.example.test/nova.jpg?a=1&amp;b=2"/>
    {visitor}<script>var toPushToDatalayer = ({body});</script>
    <script>var content = {{"brand": {{"@type": "Thing", "name": "Brand A"}}, "priceCurrency": "GBP"}};</script>"""


def gz(data):
    c = zlib.compressobj(wbits=31)
    return c.compress(data) + c.flush()


class FakeResponse(io.BytesIO):
    def __init__(self, data, total):
        super().__init__(data)
        self.headers = {"Content-Range": f"bytes 0-0/{total}"}


def archive_of(files, log=None, failures=()):
    failures = list(failures)

    def opener(request, timeout):
        if log is not None:
            log.append(request.full_url)
        if failures:
            problem = failures.pop(0)
            raise problem if isinstance(problem, Exception) else urllib.error.HTTPError(
                request.full_url, problem, "x", {}, None)
        data = files[request.full_url.removeprefix(arc.BASE)]
        first, last = request.get_header("Range").removeprefix("bytes=").split("-")
        return FakeResponse(data[int(first):int(last) + 1], len(data))
    return arc.Archive(interval=0, retries=3, opener=opener, sleep=lambda s: None)


def record(html):
    return gz(b"WARC/1.0\r\nA: b\r\n\r\nHTTP/1.1 200\r\nC: d\r\n\r\n" + html.encode())


def test_reads_product_facts_and_never_visitor_data():
    values, pid = arc.parse_archived(page())
    assert pid == "101"
    assert values == {"name": "Ring Nova", "sku": "NOVA-1", "category": "Rings\\/Gold", "brand": "Brand A",
                      "image_url": "https://img.example.test/nova.jpg?a=1&b=2", "price": "205", "currency": "GBP"}
    assert "visitor" not in json.dumps(values)


def test_category_falls_back_to_the_breadcrumb():
    crumbs = [{"item": {"name": n}} for n in ("Home", "Ring Catalogue", 'Gold "Rings"', "Ring Nova")]
    script = json.dumps({"@type": "BreadcrumbList", "itemListElement": crumbs})
    html = page().replace('"category":["Rings\\\\/Gold","Sale"]', '"category":null')
    assert '"category":null' in html
    assert arc.parse_archived(html)[0]["category"] is None
    html += f'<script type="application/ld+json">{script}</script>'
    assert arc.parse_archived(html)[0]["category"] == 'Ring Catalogue/Gold "Rings"'


def test_page_without_a_product_id_is_not_used():
    assert arc.parse_archived(VISITOR + "<title>Ring</title>")[1] is None


@pytest.mark.parametrize("url,expected", [
    ("https://www.glamira.de/Ring-Nova.html?alloy=red", "ring-nova"),
    ("https://www.glamira.ch/fr/ring-nova.html", "ring-nova"),
    ("https://www.glamira.com/rings/", None),
])
def test_slug(url, expected):
    assert arc.slug(url) == expected


def test_index_lookup_includes_the_block_before_the_first_key():
    hosts = ["com,aaa)/", "com,glamira)/a", "com,glamira)/m", "com,glamira)/z", "com,zzz)/"]
    lines = [f'{h} 2020052{i} {{"url": "https://x/{i}", "status": "200"}}' for i, h in enumerate(hosts)]
    first, second = gz("\n".join(lines[:3]).encode()), gz("\n".join(lines[3:]).encode())
    root = "cc-index/collections/C/indexes/"
    cluster = (f"com,aaa)/ 1\tcdx\t0\t{len(first)}\t1\ncom,glamira)/z 1\tcdx\t{len(first)}\t{len(second)}\t2\n"
               "com,zzz)/ 1\tcdx\t0\t1\t3\n").encode()
    index = arc.Index(archive_of({root + "cluster.idx": cluster, root + "cdx": first + second}), "C")
    assert [r["url"][-1] for r in index.lookup("com,glamira)/")] == ["1", "2", "3"]


def test_index_search_handles_keys_longer_than_one_probe():
    keys = [f"com,aaa)/{i:04d}" + "x" * 9000 for i in range(20)] + ["com,glamira)/a"]
    keys += [f"com,zzz)/{i:04d}" + "y" * 9000 for i in range(20)]
    block = gz(b'com,glamira)/a 1 {"url": "https://x/1"}')
    cluster = "".join(f"{k} 1\tcdx\t0\t{len(block)}\t1\n" for k in keys).encode()
    root = "cc-index/collections/C/indexes/"
    index = arc.Index(archive_of({root + "cluster.idx": cluster, root + "cdx": block}), "C")
    assert {r["url"] for r in index.lookup("com,glamira)/")} == {"https://x/1"}


def test_refusals_back_off_and_then_stop():
    assert archive_of({"f": b"abc"}, failures=[403, http.client.IncompleteRead(b"a", 2)]).read("f", 0, 2) == (b"abc", 3)
    log = []
    with pytest.raises(arc.ArchiveUnavailable, match="HTTP 403"):
        archive_of({"f": b"abc"}, log, failures=[403] * 9).read("f", 0, 2)
    assert len(log) == 4


def setup_db(tmp_path, pages):
    db, files = arc.open_db(tmp_path / "c.sqlite"), {}
    for i, (slug, html) in enumerate(pages):
        files[f"w{i}"] = record(html)
        db.execute("INSERT INTO captures VALUES (?,?,?,?,?,?,?,?)", (
            "C", "www.glamira.com", slug, f"https://www.glamira.com/{slug}.html", f"2020050{i + 1}000000", f"w{i}", 0,
            len(files[f"w{i}"])))
    return db, files


def test_rows_use_the_id_on_the_page_and_resume_without_repeats(tmp_path):
    db, files = setup_db(tmp_path, [("ring-a", page("102")), ("ring-b", page("103", "Ring B"))])
    log = []
    slugs = {"ring-a": {"101"}, "ring-b": {"103"}}
    arc.collect(db, archive_of(files, log), slugs, ["101", "103", "102"], workers=1)
    # ring-a now shows product 102, so nothing is recorded for 101.
    assert db.execute("SELECT product_id, name FROM results ORDER BY 1").fetchall() == [("102", "Ring Nova"), ("103", "Ring B")]
    assert dict(db.execute("SELECT outcome, count(*) FROM tried GROUP BY 1")) == {"match": 1, "other_product": 1}
    before = len(log)
    assert arc.collect(db, archive_of(files, log), slugs, ["101", "103", "102"], workers=1)["planned_this_run"] == 0
    assert len(log) == before


def test_product_outside_the_dimension_is_not_recorded(tmp_path):
    db, files = setup_db(tmp_path, [("ring-a", page("555"))])
    arc.collect(db, archive_of(files), {"ring-a": {"101"}}, ["101"], workers=1)
    assert db.execute("SELECT count(*) FROM results").fetchone() == (0,)


def test_dimension_keeps_archive_and_current_values_apart():
    archived = [{"product_id": "1", "name": "Ring Nova", "sku": "N1", "captured_at_utc": "2020-05-25"}]
    crawled = [{"product_id": "2", "status": "success", "name": "Ring Now"}]
    rows = {r["product_id"]: r for r in dim.build({"1", "2", "3"}, {"1"}, [], crawled, archived).to_pylist()}
    assert (rows["1"]["archived_name"], rows["1"]["current_name"], rows["1"]["enrichment_level"]) == (
        "Ring Nova", None, "web_archive")
    assert (rows["2"]["archived_name"], rows["2"]["enrichment_level"]) == (None, "website")
    assert rows["3"]["enrichment_level"] == "id_only"
    with pytest.raises(ValueError, match="archive: duplicate"):
        dim.build({"1"}, set(), [], [], archived * 2)
