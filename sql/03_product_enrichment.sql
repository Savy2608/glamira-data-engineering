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

-- 06: one row per product on a checkout line, classified only from recorded evidence.
-- shipping_label_fee, voucher: from the 2020 page names of these three product IDs.
-- priced_item: at least one line has a parsed listed price above 0.
-- zero_price_item: every parsed price is 0. This does not show whether the item is merchandise.
-- unknown_price: no price could be parsed on any line, so the evidence is not enough to classify it.
CREATE VIEW `YOUR_PROJECT.glamira_products_v2.vw_product_item_type` AS
WITH per_product AS (
  SELECT product_id, COUNT(*) AS checkout_item_lines, COUNT(DISTINCT order_key) AS orders_with_product,
    COUNTIF(listed_price_amount > 0) AS priced_lines, COUNTIF(listed_price_amount = 0) AS zero_price_lines,
    COUNTIF(listed_price_amount IS NULL) AS unparsed_price_lines
  FROM `YOUR_PROJECT.glamira_gold.fact_sales`
  WHERE product_id IS NOT NULL
  GROUP BY product_id
)
SELECT s.product_id, COALESCE(p.url_slug_2020, CONCAT('ID ', s.product_id)) AS product_label,
  CASE
    WHEN s.product_id = '103896' THEN 'shipping_label_fee'
    WHEN s.product_id IN ('80464', '80465') THEN 'voucher'
    WHEN s.priced_lines > 0 THEN 'priced_item'
    WHEN s.zero_price_lines > 0 THEN 'zero_price_item'
    ELSE 'unknown_price' END AS item_type,
  s.checkout_item_lines, s.orders_with_product, s.priced_lines, s.zero_price_lines, s.unparsed_price_lines
FROM per_product AS s
LEFT JOIN `YOUR_PROJECT.glamira_products_v2.dim_product` AS p USING (product_id);

-- 07: checkout lines by item type. Expect the lines to sum to 35,065 and the products to 5,830.
CREATE VIEW `YOUR_PROJECT.glamira_products_v2.vw_sales_by_item_type` AS
SELECT item_type, COUNT(*) AS distinct_products, SUM(checkout_item_lines) AS checkout_item_lines,
  ROUND(100 * SAFE_DIVIDE(SUM(checkout_item_lines), SUM(SUM(checkout_item_lines)) OVER ()), 2) AS pct_of_lines
FROM `YOUR_PROJECT.glamira_products_v2.vw_product_item_type`
GROUP BY item_type;

-- 08: top 10 merchandise. Excludes only shipping-label fees and vouchers.
-- Zero-price and unknown-price items stay in the ranking and are labeled in item_type.
CREATE VIEW `YOUR_PROJECT.glamira_products_v2.vw_top_merchandise` AS
SELECT product_id, product_label, item_type, orders_with_product, checkout_item_lines
FROM `YOUR_PROJECT.glamira_products_v2.vw_product_item_type`
WHERE item_type NOT IN ('shipping_label_fee', 'voucher')
ORDER BY orders_with_product DESC, product_id LIMIT 10;

-- 09: the same ranking for items with a listed price above 0 on at least one line.
CREATE VIEW `YOUR_PROJECT.glamira_products_v2.vw_top_priced_items` AS
SELECT product_id, product_label, item_type, orders_with_product, checkout_item_lines
FROM `YOUR_PROJECT.glamira_products_v2.vw_product_item_type`
WHERE item_type = 'priced_item'
ORDER BY orders_with_product DESC, product_id LIMIT 10;
