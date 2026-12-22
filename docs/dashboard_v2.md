# Dashboard v2

**Status:** the BigQuery views are live and match the values below. The official private Looker Studio dashboard has three pages: Executive Overview, Product Analytics and Geographic Analytics. On 2026-12-22 all BigQuery views used here were recomputed from their base tables and matched. The figures printed in the three published screenshots match those views: [Executive Overview](images/01_executive_overview.png), [Product Analytics](images/02_product_analytics.png), [Geographic Analytics](images/03_geographic_analytics.png).

The dashboard started as a copy of the v1 report. The product enrichment data comes from three views:

| Chart | Source view | Type | Dimension | Metric | Sort |
|---|---|---|---|---|---|
| Checkout lines by product category | `vw_sales_by_category` | Table with bars | `product_category` | `checkout_item_lines` | Metric, descending |
| Top 10 by distinct orders, positive list price | `vw_top_priced_items` | Table with bars | `product_label` | `orders_with_product` | Metric, descending |
| Product information coverage | `vw_enrichment_coverage` | Table | `enrichment_level` | `sold_products`, `checkout_item_lines`, `pct_of_lines` | `checkout_item_lines`, descending |

## Views for the product ranking

These four views were added on 2026-12-22 in `glamira_products_v2`. The dashboard's main product ranking uses `vw_top_priced_items`, on the Executive Overview and Product Analytics pages. The other three are for reference.

| View | Use | Main columns |
|---|---|---|
| `vw_top_merchandise` | Top 10 without shipping-label fees and vouchers | `product_label`, `orders_with_product`, `item_type` |
| `vw_top_priced_items` | Top 10 with a listed price above 0 | `product_label`, `orders_with_product` |
| `vw_sales_by_item_type` | What the 35,065 checkout lines contain | `item_type`, `checkout_item_lines`, `pct_of_lines` |
| `vw_product_item_type` | One row per sold product, for drill-down | `product_label`, `item_type`, line counts by price evidence |

Eight of the ten rows in `vw_top_merchandise` are `zero_price_item`, so show `item_type` as a column or color. Product 97507 in `vw_top_priced_items` has the page name `quotation`: it may be a custom quote. It is kept in the ranking and noted on the dashboard, because its catalog status is not verified.

## Expected values

Confirmed in BigQuery on 2026-12-22 and in DuckDB on the local files. Compare the charts with them.

| Check | Expected |
|---|---:|
| Ring lines | 17,263 |
| Lines with unknown category | 11,904 |
| Sum of all category lines | 35,065 |
| Product 103896, distinct orders | 872 |
| First row of `vw_top_merchandise` and `vw_top_priced_items` | 90736, 651 orders |
| Tenth row of `vw_top_merchandise` / `vw_top_priced_items` | 109813, 293 / 99316, 148 |
| Priced / zero-price / fee / voucher lines | 28,162 / 6,004 / 888 / 11 |
| Lines whose product has a 2020 page name | 28,137 (80.24%) |

## Notes on the data

- Category comes from the product page name recorded in 2020. "Unknown" means the name was missing or did not contain exactly one known product type.
- Only two of the top ten products have a page name. The others keep their ID; names are not guessed.
- Product 103896 is a shipping-label fee, so `vw_top_products_named` is no longer used for the product ranking.
- `orders_with_category` must not be summed across categories, because one order can contain several.
- Website prices, if collected later, are current prices. Do not combine them with 2020 sales.
