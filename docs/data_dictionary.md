# Data dictionary

Statistics come from the full v1 profile of 41,432,473 documents. "Present" means the field exists in the document; "null" combines missing and explicit null values. Blank strings are counted separately. Fields marked **PII** hold personal or linkable data and exist in raw form only on the private machine.

## 1. Source: `countly.summary` (BSON)

One document per logged event. `_id` is the primary key. `collection` names the event type; the course brief calls these types "collections", but they are values of this field inside one collection.

| Field | BSON type | Null % | Definition and notes |
|---|---|---:|---|
| `_id` | ObjectId | 0 | Event identifier. Primary key |
| `collection` | string | 0 | Event type; 27 distinct values |
| `time_stamp` | int | 0 | Event time, Unix seconds. Observed 2020-04-01 00:00:01 to 2020-06-04 10:21:32 UTC |
| `local_time` | string | <0.01 | Client-side time text; not used, because `time_stamp` is unambiguous |
| `ip` | string | 0 | **PII.** Client IP address |
| `device_id` | string | 0 | **PII.** Browser or device identifier |
| `user_id_db` | string | 0 | **PII.** Account identifier; blank in 39,440,191 events |
| `email_address` | string | <0.01 | **PII.** Blank in 39,443,524 events |
| `user_agent` | string | 0 | **PII.** Browser string |
| `resolution` | string | <0.01 | Screen size |
| `store_id` | string | 0 | Storefront identifier |
| `api_version` | string | 0 | Tracking API version |
| `current_url` | string | 0 | **PII risk.** Page URL; the query string can hold personal data |
| `referrer_url` | string | 0 | **PII risk.** Previous page; blank in 3,783,396 events |
| `product_id` | string | 46.32 | Product of the event; absent on recommendation events |
| `viewing_product_id` | string | 95.20 | Product page on which a recommendation event happened |
| `recommendation_product_id` | string | 99.47 | Recommended product that was clicked |
| `recommendation` | bool | 73.59 | Whether the view came from a recommendation |
| `show_recommendation` | string | 18.75 | Recommendation display flag, stored as text |
| `recommendation_clicked_position` | int | 99.57 | Position of the clicked recommendation |
| `recommendation_product_position` | int or string | 99.91 | Position of a recommended product; mixed types |
| `option` | list or dict | 17.21 | List of chosen product options, or a dict of listing filters |
| `cart_products` | list | 98.90 | Cart lines on cart and checkout events (see below) |
| `order_id` | int, float or string | 99.72 | **PII risk.** Order number; blank string on `checkout`, numeric on `checkout_success` |
| `price` | string | 99.55 | Listed price text in store format; `add_to_cart_action` only |
| `currency` | string | 99.55 | Currency symbol or code; `add_to_cart_action` only |
| `is_paypal` | bool | >99.99 | PayPal flag |
| `cat_id` | string | >99.99 | Category ID; almost always null |
| `collect_id` | string | 70.93 | Collection ID; blank in 9,413,260 events |
| `key_search` | string | 99.82 | **PII risk.** Free-text search |
| `utm_source`, `utm_medium` | bool or string | 73.59 | Campaign values; `false` when absent, so types are mixed |

**Nested fields**

| Path | Type | Definition |
|---|---|---|
| `cart_products[].product_id` | int | Product on the cart line |
| `cart_products[].amount` | int | Quantity as recorded |
| `cart_products[].price`, `.currency` | string | Listed price text and currency; unit or line meaning is not verified |
| `cart_products[].option` | list or string | Chosen options; an empty string when none |
| `option[].option_id`, `.value_id` | int or string | Option and value identifiers |
| `option[].option_label`, `.value_label` | string | Labels, including free text; dropped before upload |

## 2. Silver and Gold (v1)

Types are Spark/Parquet types. Silver adds these columns to the pseudonymized Bronze events and cart items.

| Column | Type | Nullable | Transformation |
|---|---|---|---|
| `event_ts`, `event_date` | timestamp, date | no | From `time_stamp`, in UTC. `event_date` partitions Silver events |
| `ip_key`, `device_key`, `user_key`, `order_key` | string | yes | `HMAC-SHA256(key, kind + NUL + value)`; same input gives the same key within one kind |
| `geo_status`, `country_code`, `country_name`, `region`, `city` | string | `geo_status` no; others yes | Left join on `ip_key`; IP2Location lookup |
| `device_type` | string | no | Coarse rule on the user agent: desktop, mobile, tablet, unknown |
| `price_text`, `currency_token` | string | yes | Text kept as recorded, within length and character limits |
| `listed_price_amount` | decimal(20,2) | yes | Parsed only for recognized formats |
| `price_parse_status` | string | no | `parsed`, `missing`, `ambiguous_separator`, `unsupported_format` |
| `currency_code` | string | yes | ISO code, for unambiguous tokens only |
| `currency_mapping_status` | string | no | `mapped`, `ambiguous`, `missing`, `unknown` |
| `money_patch_present` | bool | no | Whether a price/currency row was joined |

**`fact_sales`**: 35,065 rows, one per successful checkout event and cart line.

| Column | Type | Nullable | Role |
|---|---|---|---|
| `event_id` | string | no | Primary key, part 1 |
| `line_number` | long | no | Primary key, part 2; 1-based position in the cart |
| `order_key` | string | yes (0 null in v1) | Pseudonymized order; one order key can span several rows |
| `event_ts`, `event_date` | timestamp, date | no | `event_date` → `dim_date` |
| `store_id` | string | yes | → `dim_store` |
| `product_id` | string | yes | → `dim_product` |
| `country_code` | string | yes | → `dim_country` |
| `quantity_raw` | long | yes (0 null in v1) | Source `amount`, unchanged |
| `country_name`, `region`, `city`, `geo_status`, `device_type` | string | see above | Event context |
| Price and currency columns | | see above | Listed price only; not revenue |
| `option_ids_json` | string | yes | Option identifiers without labels |

**`daily_events`**: grain is `event_date` + `event_type` + `store_id` + `country_code`. `event_count` (long) is additive.

| Dimension | Key | Other columns |
|---|---|---|
| `dim_date` | `event_date` | `year`, `month`, `day`, `day_of_week` (1 = Sunday) |
| `dim_product` | `product_id` | none in v1; 19,557 rows |
| `dim_store`, `dim_country`, `dim_event_type` | `store_id`, `country_code`, `event_type` | none |

BigQuery does not enforce these keys. Uniqueness of the `fact_sales` key is checked by the Spark job.

## 3. Product collection (v2, local files)

**`products.csv`**: one row per `product_id` found in the seven course event types.

| Column | Definition |
|---|---|
| `product_id` | `product_id`, or `viewing_product_id` when missing. For `product_view_all_recommend_clicked`, always `viewing_product_id` |
| `source_events` and one column per event type | Event counts |
| `distinct_page_urls`, `page_url_events` | Distinct product-page URLs, and events that had one |
| `url_slug_2020` | Most frequent English page name for the product |
| `url_slug_share` | Share of English page events that used that name (0 to 1) |
| `url_slug_any_store`, `url_slug_any_store_share` | The same two values across all storefronts and languages |

**`url_candidates.csv`**: up to five pages per product. Primary key: `product_id` + `rank`. URLs keep scheme, host and path only.

**`products_crawled.parquet`**: one row per attempted `product_id`.

| Column | Definition |
|---|---|
| `status` | `success`, `inactive`, `not_found`, `id_mismatch`, `unverified_id`, `missing_data`, `robots_disallowed` or `error` (retried next run) |
| `source_url`, `final_url`, `http_status` | Requested page, page after redirects, and last HTTP status |
| `collected_at_utc` | Collection time |
| `name`, `model`, `sku`, `brand`, `category`, `collection`, `material`, `availability` | From the page's structured data. `sku` and `material` describe the default configuration |
| `price`, `price_from`, `currency` | Price of the default configuration, and starting price, in the store's currency on that date |
| `missing_fields`, `requests`, `error` | Missing values, request count and failure reason |

Values are kept only when the page itself states the same `product_id`. Failed products have no product values.

**`products_archive.parquet`**: one row per product found in the archive. Primary key: `product_id`.

| Column | Definition |
|---|---|
| `name`, `sku`, `category`, `brand` | Product facts stated on the archived page, in the page's language. `category` is the first category path, or the breadcrumb when the page lists none |
| `image_url` | Main image address (`og:image`). It shows one configuration and may no longer work |
| `price`, `currency` | Displayed price in that storefront's currency on the capture date. Not a transaction price |
| `page_language`, `source_url`, `captured_at_utc` | Page language, address, and when Common Crawl captured it |
| `archive_crawl`, `archive_file`, `archive_offset` | Exact archive record, so each row can be traced |
| `missing_fields`, `collected_at_utc` | Missing values and read time |

Page HTML is never saved. At least one archived page contained another visitor's details, so the parser reads only the product block.

## 4. `dim_product` v2

Primary key: `product_id`, non-null. 19,557 rows, the same keys as v1. Relationship: `fact_sales.product_id` → `dim_product.product_id`, many to one, by left join.

| Column | Type | Null rows | Definition |
|---|---|---:|---|
| `product_id` | string | 0 | Natural key |
| `in_sales` | bool | 0 | Appears on a successful checkout line |
| `source_events` | int64 | 0 | Events in the seven course event types |
| `url_slug_2020` | string | 526 | Page name seen in the 2020 events, used only when its share is ≥ 0.5 and it contains a letter |
| `url_slug_share` | double | 526 | Share of page events with that name |
| `url_slug_source` | string | 526 | `english_store`, or `other_store` when no English page name qualifies |
| `url_category_2020` | string | 5,438 | Product type, only when the page name contains exactly one known type word |
| `archived_*` | string | 11,122 or more | Values from `products_archive.parquet`, with source URL, capture time and crawl |
| `crawl_status` | string | 0 | Crawl result, or `not_collected` |
| `current_*` | string | 19,557 | Website values; empty until collection is authorized |
| `current_source_url`, `current_collected_at_utc` | string | 19,557 | Provenance of the `current_*` values |
| `enrichment_level` | string | 0 | Best available source: `website`, `web_archive`, `historical_url` or `id_only` |

This table is `glamira_products_v3.dim_product` in BigQuery. The dashboard uses its views. `glamira_products_v2` is an earlier build, kept for reference: it has no `url_slug_source` or `archived_*` columns and used English storefronts only.

**Item type** (`vw_product_item_type`, one row per sold product; `fact_sales` is unchanged). Rules apply in this order:

| `item_type` | Rule |
|---|---|
| `shipping_label_fee` | Product 103896; 2020 page name `shipping-label-fee` |
| `voucher` | Products 80464 and 80465; 2020 page names `gutschein-rp` and `gutschein-ornament` (German for voucher) |
| `priced_item` | At least one line with a parsed listed price above 0 |
| `zero_price_item` | At least one parsed price, and all of them are 0. Not evidence that the item is, or is not, merchandise |
| `unknown_price` | No parsed price on any line |

The view also counts `priced_lines`, `zero_price_lines` and `unparsed_price_lines` for each product. The v3 view of the same name uses the same rules.

**Source columns in the v3 views** (`vw_product_attributes`, one row per `product_id`):

| Column | Definition |
|---|---|
| `product_label` | Archived page name, else the 2020 page name, else `ID` and the product ID |
| `information_source` | `common_crawl` (archived page that states this product ID), `historical_url` or `id_only` |
| `product_category` | Product type from the archived category, else from the 2020 page name, else `unknown`. Pendants and necklaces are one group, because GLAMIRA lists pendants under necklaces |
| `category_source` | `common_crawl`, `historical_url` or `none`. It can differ from `information_source` when the archived category names no product type |

Where both sources give a product type, they agree for 99.98% of English pages (4,373 of 4,374) and 99.6% of pages in other languages, measured before one misleading category word ("Wristband new") was removed from the rules. Most other differences are wedding rings with "Chain" in their name, which the archived category corrects.

`*_2020` columns describe what the events recorded in 2020. `archived_*` columns describe the page on `archived_captured_at_utc`, between November 2019 and December 2020. `current_*` columns would describe the website on the collection date and must not be read as 2020 prices or availability.

## 5. MongoDB `ip_locations` (MongoDB, private VM)

One document per valid IP; 3,239,627 documents. `_id` is the canonical IP address, so the collection contains raw **PII** and stays on the VM. Fields: `ip`, `input_status`, `event_count`, `geo_status`, `country_code`, `country_name`, `region`, `city`.

## 6. Data quality rules

| Rule | Where | On failure |
|---|---|---|
| Input row counts equal the v1 snapshot | Spark job | Stop |
| Lookup keys non-null and unique; no orphan rows | Spark job | Stop |
| Silver and `daily_events` totals equal source events | Spark job | Stop |
| `fact_sales` key unique | Spark job | Stop |
| Missing order keys and non-positive quantities | Spark job | Report |
| BSON length prefixes valid, no truncated document | Profiler, product extraction | Stop |
| Page states the same `product_id` | Crawler | Discard values, record status |
| Page states a `product_id` that is in the dimension | Archive collector | Discard the page |
| One row per `product_id`, same keys as v1 | `dim_product` v2 | Stop |
| Sales rows unchanged by the product join (35,065) | `dim_product` v2 | Stop |
