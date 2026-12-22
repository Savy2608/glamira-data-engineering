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
