# Dashboard v2 plan

**Status:** the BigQuery views are live and match the values below. The Looker Studio charts are not built yet. `docs/images/dashboard.jpg` shows v1.

Create a copy of the v1 Looker Studio report so the original stays available. Keep all v1 charts and add the charts below.

| Chart | Source view | Type | Dimension | Metric | Sort |
|---|---|---|---|---|---|
| Checkout lines by product category | `vw_sales_by_category` | Bar | `product_category` | `checkout_item_lines` | Metric, descending |
| Top 10 products, named (replaces the ID-only chart) | `vw_top_products_named` | Bar | `product_label` | `orders_with_product` | Metric, descending |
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

## Notes to show on the dashboard

- Category comes from the product page name recorded in 2020. "Unknown" means the name was missing or did not contain exactly one known product type.
- Only two of the top ten products have a page name. The others keep their ID; names are not guessed.
- `orders_with_category` must not be summed across categories, because one order can contain several.
- Website prices, if collected later, are current prices. Do not combine them with 2020 sales.
