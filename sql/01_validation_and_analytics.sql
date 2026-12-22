-- BigQuery Standard SQL. Replace YOUR_PROJECT with your actual project ID.
-- Read-only query examples. Run each statement individually in us-central1.
-- 01: overview. Compare 41,432,473 / 35,065 / 26,079 / 26,031 / 5,830.
SELECT
  (SELECT SUM(event_count) FROM `YOUR_PROJECT.glamira_gold.daily_events`) AS total_events,
  COUNT(*) AS sales_item_rows,
  COUNT(DISTINCT event_id) AS checkout_events_with_items,
  COUNT(DISTINCT order_key) AS distinct_order_keys,
  COUNT(DISTINCT product_id) AS distinct_products
FROM `YOUR_PROJECT.glamira_gold.fact_sales`;

-- 02: event behavior.
SELECT event_type, SUM(event_count) AS total_events,
  ROUND(100 * SAFE_DIVIDE(SUM(event_count), SUM(SUM(event_count)) OVER ()), 2) AS percentage
FROM `YOUR_PROJECT.glamira_gold.daily_events`
GROUP BY event_type ORDER BY total_events DESC;

-- 03: aggregated event funnel (not sequenced sessions).
WITH funnel AS (
  SELECT CASE event_type
    WHEN 'view_product_detail' THEN 1 WHEN 'add_to_cart_action' THEN 2
    WHEN 'checkout' THEN 3 WHEN 'checkout_success' THEN 4 END AS stage,
    event_type, SUM(event_count) AS total_events
  FROM `YOUR_PROJECT.glamira_gold.daily_events`
  WHERE event_type IN ('view_product_detail','add_to_cart_action','checkout','checkout_success')
  GROUP BY stage,event_type
)
SELECT *, ROUND(100*SAFE_DIVIDE(total_events,LAG(total_events) OVER(ORDER BY stage)),2) AS event_ratio_pct,
  ROUND(100*SAFE_DIVIDE(total_events,FIRST_VALUE(total_events) OVER(ORDER BY stage)),2) AS pct_of_first_stage
FROM funnel ORDER BY stage;

-- 04: product ranking.
SELECT product_id, COUNT(DISTINCT order_key) AS orders_with_product,
  COUNT(*) AS checkout_item_lines, SUM(quantity_raw) AS observed_quantity
FROM `YOUR_PROJECT.glamira_gold.fact_sales`
WHERE product_id IS NOT NULL
GROUP BY product_id ORDER BY orders_with_product DESC, product_id LIMIT 10;

-- 05: IP-observed country ranking (not shipping country).
SELECT country_code, MAX(country_name) AS country_name,
  COUNT(DISTINCT order_key) AS distinct_orders, COUNT(*) AS checkout_item_lines
FROM `YOUR_PROJECT.glamira_gold.fact_sales`
WHERE geo_status IN ('matched','partial_match') AND country_code IS NOT NULL
  AND country_code NOT IN ('','-')
GROUP BY country_code ORDER BY distinct_orders DESC, country_code LIMIT 10;

-- 06: daily trends. Count order keys per UTC date; not additive across dates.
SELECT event_date, COUNT(DISTINCT order_key) AS daily_orders,
  COUNT(DISTINCT event_id) AS checkout_success_events, COUNT(*) AS checkout_item_lines
FROM `YOUR_PROJECT.glamira_gold.fact_sales`
GROUP BY event_date ORDER BY event_date;

-- 07: quality; prices are listed amounts only, not verified revenue.
SELECT price_parse_status,currency_mapping_status,COUNT(*) AS line_count
FROM `YOUR_PROJECT.glamira_gold.fact_sales`
GROUP BY price_parse_status,currency_mapping_status ORDER BY line_count DESC;

-- 08: uniqueness and completeness checks. Expect 0 issues.
SELECT COUNT(*) AS duplicate_line_keys FROM (
  SELECT event_id,line_number FROM `YOUR_PROJECT.glamira_gold.fact_sales`
  GROUP BY event_id,line_number HAVING COUNT(*) > 1
);
SELECT COUNTIF(order_key IS NULL) AS missing_order_keys,
  COUNTIF(quantity_raw IS NULL OR quantity_raw <= 0) AS invalid_quantity_rows
FROM `YOUR_PROJECT.glamira_gold.fact_sales`;
