-- BigQuery Standard SQL. Product enrichment v2; reads the v1 dataset and never changes it.
-- Replace YOUR_PROJECT, then run each statement separately after 06_load_dim_product_v2.sh.

-- 01: grain. Expect 19,557 rows, 19,557 distinct keys, 0 null keys.
SELECT COUNT(*) AS row_count, COUNT(DISTINCT product_id) AS distinct_keys,
  COUNTIF(product_id IS NULL) AS null_keys
FROM `YOUR_PROJECT.glamira_products_v2.dim_product`;

-- 02: the join must keep all 35,065 sales lines. Expect equal counts and 0 unmatched.
SELECT (SELECT COUNT(*) FROM `YOUR_PROJECT.glamira_gold.fact_sales`) AS sales_lines,
  COUNT(*) AS lines_after_join, COUNTIF(p.product_id IS NULL AND s.product_id IS NOT NULL) AS unmatched
FROM `YOUR_PROJECT.glamira_gold.fact_sales` AS s
LEFT JOIN `YOUR_PROJECT.glamira_products_v2.dim_product` AS p USING (product_id);

-- 03: reporting view. Unknown categories stay visible instead of being dropped.
CREATE VIEW `YOUR_PROJECT.glamira_products_v2.vw_sales_by_category` AS
SELECT COALESCE(p.url_category_2020, 'unknown') AS product_category,
  COUNT(DISTINCT s.product_id) AS distinct_products, COUNT(*) AS checkout_item_lines,
  COUNT(DISTINCT s.order_key) AS orders_with_category
FROM `YOUR_PROJECT.glamira_gold.fact_sales` AS s
LEFT JOIN `YOUR_PROJECT.glamira_products_v2.dim_product` AS p USING (product_id)
GROUP BY product_category;

-- 04: v1 top products with readable names. The ranking must equal vw_top_products.
-- Products without a usable 2020 page name keep their ID as the label.
CREATE VIEW `YOUR_PROJECT.glamira_products_v2.vw_top_products_named` AS
SELECT s.product_id, COALESCE(MAX(p.url_slug_2020), CONCAT('ID ', s.product_id)) AS product_label,
  COALESCE(MAX(p.url_category_2020), 'unknown') AS product_category,
  COUNT(DISTINCT s.order_key) AS orders_with_product, COUNT(*) AS checkout_item_lines
FROM `YOUR_PROJECT.glamira_gold.fact_sales` AS s
LEFT JOIN `YOUR_PROJECT.glamira_products_v2.dim_product` AS p USING (product_id)
WHERE s.product_id IS NOT NULL
GROUP BY s.product_id ORDER BY orders_with_product DESC, s.product_id LIMIT 10;

-- 05: coverage, so the dashboard shows how much of sales is described.
CREATE VIEW `YOUR_PROJECT.glamira_products_v2.vw_enrichment_coverage` AS
SELECT COALESCE(p.enrichment_level, 'no_product_row') AS enrichment_level,
  COUNT(DISTINCT s.product_id) AS sold_products, COUNT(*) AS checkout_item_lines,
  ROUND(100 * SAFE_DIVIDE(COUNT(*), SUM(COUNT(*)) OVER ()), 2) AS pct_of_lines
FROM `YOUR_PROJECT.glamira_gold.fact_sales` AS s
LEFT JOIN `YOUR_PROJECT.glamira_products_v2.dim_product` AS p USING (product_id)
GROUP BY enrichment_level;
