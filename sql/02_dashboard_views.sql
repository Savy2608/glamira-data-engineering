-- BigQuery Standard SQL. The six v1 reporting views, exported from the live dataset on 2026-12-22.
-- Replace YOUR_PROJECT and use a fresh authorized dataset. CREATE VIEW does not overwrite existing views.
-- Run each statement separately, then set chart sort explicitly in Looker Studio.

CREATE VIEW `YOUR_PROJECT.glamira_gold.vw_kpi` AS
SELECT
  (SELECT SUM(event_count)
   FROM `YOUR_PROJECT.glamira_gold.daily_events`) AS total_events,
  COUNT(DISTINCT order_key) AS distinct_orders,
  COUNT(DISTINCT product_id) AS distinct_products,
  COUNT(*) AS sales_item_rows
FROM `YOUR_PROJECT.glamira_gold.fact_sales`;

CREATE VIEW `YOUR_PROJECT.glamira_gold.vw_customer_behavior` AS
SELECT
  event_type,
  SUM(event_count) AS total_events
FROM `YOUR_PROJECT.glamira_gold.daily_events`
GROUP BY event_type;

CREATE VIEW `YOUR_PROJECT.glamira_gold.vw_shopping_funnel` AS
SELECT
  CASE event_type
    WHEN 'view_product_detail' THEN 1
    WHEN 'add_to_cart_action' THEN 2
    WHEN 'checkout' THEN 3
    WHEN 'checkout_success' THEN 4
  END AS stage,
  event_type,
  SUM(event_count) AS total_events
FROM `YOUR_PROJECT.glamira_gold.daily_events`
WHERE event_type IN (
  'view_product_detail',
  'add_to_cart_action',
  'checkout',
  'checkout_success'
)
GROUP BY stage, event_type;

CREATE VIEW `YOUR_PROJECT.glamira_gold.vw_top_products` AS
SELECT
  product_id,
  COUNT(DISTINCT order_key) AS orders_with_product
FROM `YOUR_PROJECT.glamira_gold.fact_sales`
WHERE product_id IS NOT NULL
GROUP BY product_id
ORDER BY orders_with_product DESC, product_id
LIMIT 10;

CREATE VIEW `YOUR_PROJECT.glamira_gold.vw_top_countries` AS
SELECT
  country_code,
  MAX(country_name) AS country_name,
  COUNT(DISTINCT order_key) AS distinct_orders
FROM `YOUR_PROJECT.glamira_gold.fact_sales`
WHERE geo_status IN ('matched', 'partial_match')
  AND country_code IS NOT NULL
  AND country_code NOT IN ('', '-')
GROUP BY country_code
ORDER BY distinct_orders DESC, country_code
LIMIT 10;

CREATE VIEW `YOUR_PROJECT.glamira_gold.vw_daily_trend` AS
SELECT
  event_date,
  COUNT(DISTINCT order_key) AS daily_orders
FROM `YOUR_PROJECT.glamira_gold.fact_sales`
GROUP BY event_date;
