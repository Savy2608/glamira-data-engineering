# Dashboard v2

**Status:** the BigQuery views are live and match the values below. The official private Looker Studio dashboard has three pages: Executive Overview, Product Analytics and Geographic Analytics. On 2026-12-22 all BigQuery views used here were recomputed from their base tables and matched. The figures printed in the three published screenshots match those views: [Executive Overview](images/01_executive_overview.png), [Product Analytics](images/02_product_analytics.png), [Geographic Analytics](images/03_geographic_analytics.png).

The dashboard started as a copy of the v1 report. The product charts now use the [version 3 views](#version-3-views). Until 2026-12-23 they used these v2 views:

| Chart | Source view | Type | Dimension | Metric | Sort |
|---|---|---|---|---|---|
| Checkout lines by product category | `vw_sales_by_category` | Table with bars | `product_category` | `checkout_item_lines` | Metric, descending |
| Top 10 by distinct orders, positive list price | `vw_top_priced_items` | Table with bars | `product_label` | `orders_with_product` | Metric, descending |
| Product information coverage | `vw_enrichment_coverage` | Table | `enrichment_level` | `sold_products`, `checkout_item_lines`, `pct_of_lines` | `checkout_item_lines`, descending |

## Version 2 item-type views

These four views were added on 2026-12-22 in `glamira_products_v2`. They are kept for reference; the dashboard now uses the v3 view `vw_top_priced_items`.

| View | Use | Main columns |
|---|---|---|
| `vw_top_merchandise` | Top 10 without shipping-label fees and vouchers | `product_label`, `orders_with_product`, `item_type` |
| `vw_top_priced_items` | Top 10 with a listed price above 0 | `product_label`, `orders_with_product` |
| `vw_sales_by_item_type` | What the 35,065 checkout lines contain | `item_type`, `checkout_item_lines`, `pct_of_lines` |
| `vw_product_item_type` | One row per sold product, for drill-down | `product_label`, `item_type`, line counts by price evidence |

Eight of the ten rows in `vw_top_merchandise` are `zero_price_item`, so show `item_type` as a column or color. Product 97507 in `vw_top_priced_items` has the page name `quotation`: it may be a custom quote. It is kept in the ranking and noted on the dashboard, because its catalog status is not verified.

## Version 3 views

Created on 2026-12-23 in `glamira_products_v3`. The Executive Overview and Product Analytics pages use them, and the figures printed in the screenshots of 2026-12-23 match the values below.

| Chart | View | Dimension | Metric | Also show |
|---|---|---|---|---|
| Top 10 priced items | `vw_top_priced_items` | `product_label` | `orders_with_product` | `information_source`, `sku` |
| Checkout lines by category | `vw_sales_by_category` | `product_category` | `checkout_item_lines` | `lines_from_common_crawl`, `lines_from_historical_url`, `lines_without_source` |
| Product information coverage | `vw_product_information_coverage` | `information_source` | `checkout_item_lines` | `sold_products`, `pct_of_lines`, `lines_with_category`, `lines_with_sku` |

`vw_product_attributes` and `vw_product_item_type` support these three and can be used for drill-down.

| Check | Expected |
|---|---:|
| Total lines in `vw_sales_by_category` and in `vw_product_information_coverage` | 35,065 |
| Ring / necklace or pendant / earring / bracelet lines | 19,703 / 3,390 / 2,166 / 643 |
| Unknown category lines | 7,881 (6,001 zero-price, 1,880 priced) |
| Shipping-label fee / voucher lines, shown as their own rows | 888 / 11 |
| Lines by source: `common_crawl` / `historical_url` / `id_only` | 20,510 (58.49%) / 8,543 (24.36%) / 6,012 (17.15%) |
| First and tenth priced item | GLAMIRA Ring Gratia, 651 / Sense Muse 4 mm, 148 |

- The priced ranking has the same products, order and counts as v2; only the labels change. Nine of the ten have archived names and SKUs. Product 97507 (`quotation`) has only its 2020 page name.
- Labels can be in another language when no English page was archived. `page_language` in `vw_product_attributes` shows it.
- `image_url` shows one configuration and may no longer load. The images belong to GLAMIRA.

## Expected values (v2)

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
