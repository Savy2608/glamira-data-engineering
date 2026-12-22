# Dashboard v2

**Status:** the BigQuery views are live and match the values below. The official private Looker Studio dashboard has three pages: Executive Overview, Product Analytics and Geographic Analytics. On 2026-12-22 all nine BigQuery views were recomputed from their base tables and matched. The final page layouts were not re-checked against the views in this review. `docs/images/dashboard.jpg` shows the original one-page version.

The dashboard started as a copy of the v1 report. The product enrichment data comes from three views:

| Chart | Source view | Type | Dimension | Metric | Sort |
|---|---|---|---|---|---|
| Checkout lines by product category | `vw_sales_by_category` | Table with bars | `product_category` | `checkout_item_lines` | Metric, descending |
| Top 10 products, named | `vw_top_products_named` | Table with bars | `product_label` | `orders_with_product` | Metric, descending |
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
- Product 103896 is a shipping-label fee, and seven others in the top ten are zero-price items. Only 90736 and 94244 are priced jewelry.
- `orders_with_category` must not be summed across categories, because one order can contain several.
- Website prices, if collected later, are current prices. Do not combine them with 2020 sales.
