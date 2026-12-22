# Dashboard v2

**Status:** the BigQuery views are live and match the values below. The private Looker Studio report has two pages: the copied v1 charts and a product enrichment page with the three charts below and source notes. The data behind the three charts was checked against the values below. How the bar charts look on screen has not been checked yet. `docs/images/dashboard.jpg` shows v1.

The report is a copy, so the original v1 report stays available for comparison. The second page adds these charts:

| Chart | Source view | Type | Dimension | Metric | Sort |
|---|---|---|---|---|---|
| Checkout lines by product category | `vw_sales_by_category` | Bar | `product_category` | `checkout_item_lines` | Metric, descending |
| Top 10 products, named | `vw_top_products_named` | Bar | `product_label` | `orders_with_product` | Metric, descending |
| Product information coverage | `vw_enrichment_coverage` | Table | `enrichment_level` | `sold_products`, `checkout_item_lines`, `pct_of_lines` | `checkout_item_lines`, descending |

## Expected values

Confirmed in BigQuery on 2026-12-22 and in DuckDB on the local files. Compare the charts with them.

| Check | Expected |
|---|---:|
| Ring lines | 17,263 |
| Lines with unknown category | 11,904 |
| Sum of all category lines | 35,065 |
| Product 103896, distinct orders | 872 |
| Lines whose product has a 2020 page name | 28,137 (80.24%) |

## Notes on the data

- Category comes from the product page name recorded in 2020. "Unknown" means the name was missing or did not contain exactly one known product type.
- Only two of the top ten products have a page name. The others keep their ID; names are not guessed.
- `orders_with_category` must not be summed across categories, because one order can contain several.
- Website prices, if collected later, are current prices. Do not combine them with 2020 sales.
