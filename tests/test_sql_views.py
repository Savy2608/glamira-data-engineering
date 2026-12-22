"""Run the repository's BigQuery view definitions on synthetic rows (translated to DuckDB)."""
import re
from pathlib import Path

import duckdb
import pytest
import sqlglot

SQL = Path(__file__).resolve().parents[1] / "sql"
FEE, VOUCHER = "103896", "80464"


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
    for schema in ("glamira_gold", "glamira_products_v2"):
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
    create_views(con, "02_dashboard_views.sql")
    create_views(con, "03_product_enrichment.sql")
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
