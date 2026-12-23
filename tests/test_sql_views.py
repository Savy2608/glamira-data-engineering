"""Run the repository's BigQuery view definitions on synthetic rows (translated to DuckDB)."""
import re
from pathlib import Path

import duckdb
import pytest
import sqlglot

SQL = Path(__file__).resolve().parents[1] / "sql"
FEE, VOUCHER = "103896", "80464"


def archived(pid, slug, url_category, name, category, language="en"):
    return (pid, slug, url_category, name, category, f"SKU-{pid}", "https://img.example.test/x.jpg", language,
            f"https://www.example.test/{pid}.html", "2020-05-25T00:00:00+00:00")


def from_url(pid, slug, url_category):
    return (pid, slug, url_category, *[None] * 7)


V3 = [archived("ring", "glamira-ring-a", "ring", "GLAMIRA Ring A", "Ring Catalogue/Rings"),
      archived("mixed", None, None, "Boucles A", "Femme/Boucles d'oreilles", "fr"),
      archived("p00", "x-pendant", "pendant", "Pendant P", "Surprise Deals"),  # no product word: URL category
      archived("p01", "celtic-chain", "chain", "Celtic Chain", "Poročni prstani - katalog", "sl"),
      from_url("p02", "glamira-necklace-b", "necklace"), from_url("p03", "mystery", None),
      from_url(FEE, "shipping-label-fee", None), from_url(VOUCHER, "gutschein-rp", None)]


def create_views(db, name):
    for statement in re.findall(r"^CREATE VIEW .*?;$", (SQL / name).read_text(), re.S | re.M):
        db.execute(sqlglot.transpile(statement, read="bigquery", write="duckdb")[0])


def sale(event, product, price, line=1):
    return (f"e{event}", line, f"o{event}", "2020-04-01", "DE", "Germany", "matched", product, price)


@pytest.fixture
def db():
    rows = [sale(i, FEE, 10) for i in range(9)] + [sale(20 + i, VOUCHER, 50) for i in range(8)]
    rows += [sale(40 + i, "free", 0) for i in range(7)] + [sale(47, "free", None)]
    rows += [sale(60 + i, "nameless", None) for i in range(5)]
    rows += [sale(70, "mixed", 0), sale(71, "mixed", 99), sale(72, "mixed", None)]
    rows += [sale(80, "ring", 200), sale(80, "ring", 200, line=2), sale(81, "ring", None)]
    rows += [sale(90 + i, f"p{i:02}", 5) for i in range(12)]  # more than ten products, all tied
    rows += [sale(110, None, 5)]
    con = duckdb.connect()
    con.execute("ATTACH ':memory:' AS YOUR_PROJECT")
    for schema in ("glamira_gold", "glamira_products_v2", "glamira_products_v3"):
        con.execute(f"CREATE SCHEMA YOUR_PROJECT.{schema}")
    con.execute("""CREATE TABLE YOUR_PROJECT.glamira_gold.fact_sales (event_id TEXT, line_number BIGINT,
        order_key TEXT, event_date DATE, country_code TEXT, country_name TEXT, geo_status TEXT,
        product_id TEXT, listed_price_amount DECIMAL(20,2))""")
    con.executemany("INSERT INTO YOUR_PROJECT.glamira_gold.fact_sales VALUES (?,?,?,?,?,?,?,?,?)", rows)
    con.execute("CREATE TABLE YOUR_PROJECT.glamira_gold.daily_events (event_type TEXT, event_count BIGINT)")
    con.execute("INSERT INTO YOUR_PROJECT.glamira_gold.daily_events VALUES "
                "('view_product_detail', 100), ('checkout_success', 7), ('checkout_success', 3)")
    con.execute("""CREATE TABLE YOUR_PROJECT.glamira_products_v2.dim_product AS
        SELECT 'ring' AS product_id, 'glamira-ring-a' AS url_slug_2020, 'ring' AS url_category_2020,
        'historical_url' AS enrichment_level""")
    con.execute("""CREATE TABLE YOUR_PROJECT.glamira_products_v3.dim_product (product_id TEXT, in_sales BOOLEAN,
        url_slug_2020 TEXT, url_category_2020 TEXT, archived_name TEXT, archived_category TEXT, archived_sku TEXT,
        archived_image_url TEXT, archived_language TEXT, archived_source_url TEXT, archived_captured_at_utc TEXT)""")
    con.executemany("INSERT INTO YOUR_PROJECT.glamira_products_v3.dim_product VALUES (?,true,?,?,?,?,?,?,?,?,?)", V3)
    create_views(con, "02_dashboard_views.sql")
    create_views(con, "03_product_enrichment.sql")
    create_views(con, "04_dashboard_views_v3.sql")
    con.execute("USE YOUR_PROJECT.glamira_products_v2")
    yield con
    con.close()


def test_item_type_uses_only_recorded_evidence(db):
    types = dict(db.execute("SELECT product_id, item_type FROM vw_product_item_type").fetchall())
    assert types[FEE] == "shipping_label_fee" and types[VOUCHER] == "voucher"
    assert types["free"] == "zero_price_item"  # one line without a parsed price does not change the others
    assert types["nameless"] == "unknown_price"  # no parsed price: not assumed to be free or merchandise
    assert types["mixed"] == "priced_item" and types["ring"] == "priced_item"
    assert None not in types and len(types) == 18


def test_item_type_view_keeps_grain_and_every_line(db):
    total, keys, lines = db.execute("SELECT COUNT(*), COUNT(DISTINCT product_id), SUM(checkout_item_lines) "
                                    "FROM vw_product_item_type").fetchone()
    sold = db.execute("SELECT COUNT(*) FROM YOUR_PROJECT.glamira_gold.fact_sales "
                      "WHERE product_id IS NOT NULL").fetchone()[0]
    assert total == keys and lines == sold
    assert db.execute("SELECT COUNT(*) FROM vw_product_item_type WHERE priced_lines + zero_price_lines "
                      "+ unparsed_price_lines <> checkout_item_lines").fetchone()[0] == 0
    assert db.execute("SELECT SUM(checkout_item_lines) FROM vw_sales_by_item_type").fetchone()[0] == sold


def test_top_merchandise_excludes_only_fees_and_vouchers(db):
    rows = db.execute("SELECT product_id, item_type, orders_with_product FROM vw_top_merchandise").fetchall()
    assert len(rows) == 10
    assert rows[:3] == [("free", "zero_price_item", 8), ("nameless", "unknown_price", 5), ("mixed", "priced_item", 3)]
    assert not {FEE, VOUCHER} & {r[0] for r in rows}
    assert [r[0] for r in rows[4:]] == [f"p{i:02}" for i in range(6)]  # ties are broken by product_id


def test_top_priced_items_and_labels(db):
    rows = db.execute("SELECT product_id, product_label, item_type, orders_with_product, checkout_item_lines "
                      "FROM vw_top_priced_items").fetchall()
    assert rows[0][:2] == ("mixed", "ID mixed")
    assert rows[1] == ("ring", "glamira-ring-a", "priced_item", 2, 3)  # orders, not lines
    assert len(rows) == 10 and {r[2] for r in rows} == {"priced_item"}


def test_v1_views_still_count_every_line(db):
    kpi = db.execute("SELECT total_events, distinct_orders, sales_item_rows FROM "
                     "YOUR_PROJECT.glamira_gold.vw_kpi").fetchone()
    rows, orders = db.execute("SELECT COUNT(*), COUNT(DISTINCT order_key) FROM "
                              "YOUR_PROJECT.glamira_gold.fact_sales").fetchone()
    assert kpi == (110, orders, rows)
    first = db.execute("SELECT product_id FROM YOUR_PROJECT.glamira_gold.vw_top_products "
                       "ORDER BY orders_with_product DESC LIMIT 1").fetchone()
    assert first == (FEE,)  # v1 ranking is unchanged and still includes fees


def v3(db, query):
    return db.execute(query.replace("V3.", "YOUR_PROJECT.glamira_products_v3.")).fetchall()


def test_v3_prefers_archived_pages_and_names_the_source(db):
    rows = {r[0]: r[1:] for r in v3(db, "SELECT product_id, product_label, information_source, product_category, "
                                        "category_source FROM V3.vw_product_attributes")}
    assert rows["ring"] == ("GLAMIRA Ring A", "common_crawl", "ring", "common_crawl")
    assert rows["mixed"] == ("Boucles A", "common_crawl", "earring", "common_crawl")
    assert rows["p00"] == ("Pendant P", "common_crawl", "necklace / pendant", "historical_url")
    assert rows["p01"] == ("Celtic Chain", "common_crawl", "ring", "common_crawl")
    assert rows["p02"] == ("glamira-necklace-b", "historical_url", "necklace / pendant", "historical_url")
    assert rows["p03"] == ("mystery", "historical_url", "unknown", "none")


@pytest.mark.parametrize("category,expected", [
    ("Women/Earring Catalogue/Earrings", "earring"), ("Damenschmuck/Ohrringe", "earring"), ("Oorringen", "earring"),
    ("Wedding rings - Catalog/Men's ring", "ring"), ("Trauring - Katalog", "ring"), ("Обручки - Каталог", "ring"),
    ("Women/Necklace Catalogue/Necklaces", "necklace / pendant"), ("Bracelet de Cheville", "anklet"),
    ("Boutons de Manchettes", "cufflink"), ("Auskarai į nosį", "nose pin"), ("Surprise Deals", "unknown"), (None, "unknown"),
])
def test_v3_category_words(db, category, expected):
    db.execute("INSERT INTO YOUR_PROJECT.glamira_products_v3.dim_product (product_id, archived_name, archived_category) "
               "VALUES ('new', 'N', ?)", [category])
    assert v3(db, "SELECT product_category FROM V3.vw_product_attributes WHERE product_id = 'new'") == [(expected,)]


def test_v3_item_types_and_ranking_equal_v2(db):
    columns = "product_id, item_type, checkout_item_lines, orders_with_product, priced_lines, zero_price_lines"
    query = f"SELECT {columns} FROM {{}}vw_product_item_type ORDER BY 1"
    assert v3(db, query.format("V3.")) == db.execute(query.format("")).fetchall()
    ranking = "SELECT product_id, orders_with_product, checkout_item_lines FROM {}vw_top_priced_items"
    rows = v3(db, ranking.format("V3."))
    assert rows == db.execute(ranking.format("")).fetchall()
    assert len(rows) == 10 and not {FEE, VOUCHER, "free", "nameless"} & {r[0] for r in rows}


def test_v3_category_and_coverage_keep_every_line(db):
    total = db.execute("SELECT COUNT(*) FROM YOUR_PROJECT.glamira_gold.fact_sales").fetchone()[0]
    lines = dict(v3(db, "SELECT product_category, checkout_item_lines FROM V3.vw_sales_by_category"))
    assert sum(lines.values()) == total
    assert lines["shipping label fee"] == 9 and lines["voucher"] == 8  # visible, but not jewelry
    assert v3(db, "SELECT COUNT(*) FROM V3.vw_sales_by_category WHERE lines_from_common_crawl + "
                  "lines_from_historical_url + lines_without_source <> checkout_item_lines") == [(0,)]
    coverage = {r[0]: r[1:] for r in v3(db, "SELECT information_source, checkout_item_lines, lines_with_sku "
                                           "FROM V3.vw_product_information_coverage")}
    assert sum(r[0] for r in coverage.values()) == total
    assert coverage["common_crawl"] == (8, 8) and coverage["historical_url"][1] == 0
