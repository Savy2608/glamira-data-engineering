-- BigQuery Standard SQL. Dashboard views on the v3 product dimension; reads v1 and v3 tables and never changes them.
-- Replace YOUR_PROJECT, then run each statement separately, in order.
-- Sources, best first:
--   common_crawl    archived product page that states this product ID
--   historical_url  page name recorded in the April-June 2020 events
--   id_only / none  no usable information; nothing is guessed

-- 01: one row per product with its best available name and category, and where each came from.
-- Archived categories are in about 25 languages. They are grouped by the product word they contain, and
-- earrings are tested before rings. GLAMIRA files pendants under necklaces, so the two form one group.
-- Categories without a product word (for example "Surprise Deals") fall back to the URL category.
CREATE VIEW `YOUR_PROJECT.glamira_products_v3.vw_product_attributes` AS
WITH typed AS (
  SELECT *, CASE
      WHEN REGEXP_CONTAINS(LOWER(archived_category), r'nose pin|auskarai į nosį|brnjica u nosi|pines nariz|neus pinnen') THEN 'nose pin'
      WHEN REGEXP_CONTAINS(LOWER(archived_category), r'anklet|cadena tobillera|bracelet de cheville|lanac gležanj|cavigliera|kāju sprādze|kulkšnies|гривни за глезена') THEN 'anklet'
      WHEN REGEXP_CONTAINS(LOWER(archived_category), r'cufflink|gemelos|gemelli|boutons de manchettes|manschett|manchetk|manžet|manšete|sąsagos|aproču pogas|mandzsetta|spinki do mankiet|kol düğmesi|butoni') THEN 'cufflink'
      WHEN REGEXP_CONTAINS(LOWER(archived_category), r'brooch|broche') THEN 'brooch'
      WHEN REGEXP_CONTAINS(LOWER(archived_category), r'earring|pendientes|orecchini|boucles d|uhani|auskar|minđuš|naušnic|oorbel|oorring|ohrring|örhäng|ørepynt|øredobb|fülbeval|cercei|küpe|сережки') THEN 'earring'
      WHEN REGEXP_CONTAINS(LOWER(archived_category), r'bracelet|pulsera|bangle|zapestnic|apyrank|rokassprādz|narukvic|armband|karkötő|náramky|bileklik') THEN 'bracelet'
      WHEN REGEXP_CONTAINS(LOWER(archived_category), r'necklace|pendant|collar|colgante|ciondoli|pendentif|collier|ogrlic|vėrini|halsketting|halskette|halsband|halskæde|náhrdelník|kaelakee|naszyjnik|kolye|coliere|dây chuyền|kalung|колиета') THEN 'necklace / pendant'
      WHEN REGEXP_CONTAINS(LOWER(archived_category), r'\brings?\b|anillo|alianza|anelli|fedi nuziali|bague|alliance|prstan|prsten|prstene|obrúčky|žied|gredzen|ringen|damesring|ringar|\bringe|-ringe|\bringer|gifteringer|bryllupsringe|trauring|gyűrű|pierścion|sõrmus|обручки|alyans|inele|cincin|anéis|alianças|戒指') THEN 'ring'
    END AS archived_type
  FROM `YOUR_PROJECT.glamira_products_v3.dim_product`
)
SELECT product_id, in_sales,
  COALESCE(archived_name, url_slug_2020, CONCAT('ID ', product_id)) AS product_label,
  CASE WHEN archived_name IS NOT NULL THEN 'common_crawl'
    WHEN url_slug_2020 IS NOT NULL THEN 'historical_url' ELSE 'id_only' END AS information_source,
  COALESCE(archived_type, CASE WHEN url_category_2020 IN ('pendant', 'necklace') THEN 'necklace / pendant'
    ELSE url_category_2020 END, 'unknown') AS product_category,
  CASE WHEN archived_type IS NOT NULL THEN 'common_crawl'
    WHEN url_category_2020 IS NOT NULL THEN 'historical_url' ELSE 'none' END AS category_source,
  archived_sku AS sku, archived_image_url AS image_url, archived_language AS page_language,
  archived_source_url AS source_url, archived_captured_at_utc AS captured_at_utc
FROM typed;

-- 02: one row per product on a checkout line. The item_type rules are the same as in the v2 view.
CREATE VIEW `YOUR_PROJECT.glamira_products_v3.vw_product_item_type` AS
WITH per_product AS (
  SELECT product_id, COUNT(*) AS checkout_item_lines, COUNT(DISTINCT order_key) AS orders_with_product,
    COUNTIF(listed_price_amount > 0) AS priced_lines, COUNTIF(listed_price_amount = 0) AS zero_price_lines,
    COUNTIF(listed_price_amount IS NULL) AS unparsed_price_lines
  FROM `YOUR_PROJECT.glamira_gold.fact_sales`
  WHERE product_id IS NOT NULL
  GROUP BY product_id
)
SELECT s.product_id, COALESCE(a.product_label, CONCAT('ID ', s.product_id)) AS product_label,
  COALESCE(a.information_source, 'id_only') AS information_source,
  CASE
    WHEN s.product_id = '103896' THEN 'shipping_label_fee'
    WHEN s.product_id IN ('80464', '80465') THEN 'voucher'
    WHEN s.priced_lines > 0 THEN 'priced_item'
    WHEN s.zero_price_lines > 0 THEN 'zero_price_item'
    ELSE 'unknown_price' END AS item_type,
  COALESCE(a.product_category, 'unknown') AS product_category, COALESCE(a.category_source, 'none') AS category_source,
  a.sku, a.image_url, a.page_language, a.source_url, a.captured_at_utc,
  s.checkout_item_lines, s.orders_with_product, s.priced_lines, s.zero_price_lines, s.unparsed_price_lines
FROM per_product AS s
LEFT JOIN `YOUR_PROJECT.glamira_products_v3.vw_product_attributes` AS a USING (product_id);

-- 03: top 10 items with a listed price above 0 on at least one line. Excludes shipping-label fees, vouchers
-- and zero-price items. The products, order and counts must equal the v2 view; only the labels can differ.
CREATE VIEW `YOUR_PROJECT.glamira_products_v3.vw_top_priced_items` AS
SELECT product_id, product_label, information_source, sku, product_category, category_source, image_url,
  orders_with_product, checkout_item_lines
FROM `YOUR_PROJECT.glamira_products_v3.vw_product_item_type`
WHERE item_type = 'priced_item'
ORDER BY orders_with_product DESC, product_id LIMIT 10;

-- 04: every checkout line by category. Fees and vouchers have their own rows, so they are neither counted
-- as jewelry nor dropped. The three source columns add up to checkout_item_lines. Expect a total of 35,065.
CREATE VIEW `YOUR_PROJECT.glamira_products_v3.vw_sales_by_category` AS
WITH lines AS (
  SELECT s.product_id, s.order_key, COALESCE(p.category_source, 'none') AS category_source,
    CASE p.item_type WHEN 'shipping_label_fee' THEN 'shipping label fee' WHEN 'voucher' THEN 'voucher'
      ELSE COALESCE(p.product_category, 'unknown') END AS product_category
  FROM `YOUR_PROJECT.glamira_gold.fact_sales` AS s
  LEFT JOIN `YOUR_PROJECT.glamira_products_v3.vw_product_item_type` AS p USING (product_id)
)
SELECT product_category, COUNT(DISTINCT product_id) AS distinct_products, COUNT(*) AS checkout_item_lines,
  COUNT(DISTINCT order_key) AS orders_with_category,
  COUNTIF(category_source = 'common_crawl') AS lines_from_common_crawl,
  COUNTIF(category_source = 'historical_url') AS lines_from_historical_url,
  COUNTIF(category_source = 'none') AS lines_without_source,
  ROUND(100 * SAFE_DIVIDE(COUNT(*), SUM(COUNT(*)) OVER ()), 2) AS pct_of_lines
FROM lines
GROUP BY product_category;

-- 05: how much is known about what was sold, by best source. Expect a total of 35,065 lines.
CREATE VIEW `YOUR_PROJECT.glamira_products_v3.vw_product_information_coverage` AS
WITH lines AS (
  SELECT s.product_id, COALESCE(p.information_source, 'id_only') AS information_source,
    p.product_category, p.sku, p.image_url
  FROM `YOUR_PROJECT.glamira_gold.fact_sales` AS s
  LEFT JOIN `YOUR_PROJECT.glamira_products_v3.vw_product_item_type` AS p USING (product_id)
)
SELECT information_source, COUNT(DISTINCT product_id) AS sold_products, COUNT(*) AS checkout_item_lines,
  COUNTIF(product_category <> 'unknown') AS lines_with_category, COUNTIF(sku IS NOT NULL) AS lines_with_sku,
  COUNTIF(image_url IS NOT NULL) AS lines_with_image_url,
  ROUND(100 * SAFE_DIVIDE(COUNT(*), SUM(COUNT(*)) OVER ()), 2) AS pct_of_lines
FROM lines
GROUP BY information_source;
