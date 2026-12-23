# GLAMIRA E-commerce Data Engineering Pipeline

A batch pipeline on Google Cloud that turns a 33.53 GB MongoDB BSON export (41.4 million e-commerce events) into a reconciled Bronze → Silver → Gold warehouse in BigQuery, with a Looker Studio dashboard on top.

**Author:** Vy Ngo · **Data period:** April 1 – June 4, 2020 (UTC) · **Status:** batch `v1` completed; product enrichment `v2` loaded to BigQuery; educational project, not a production service

**Contents:** [Overview](#project-overview) · [Results](#key-results) · [Architecture](#end-to-end-data-architecture) · [Data model](#data-warehouse-and-dimensional-modeling) · [Data quality](#data-quality-and-validation) · [Dashboard](#analytics-dashboard) · [Setup](#setup-and-reproduction) · [Trade-offs](#engineering-decisions-and-trade-offs) · [Limitations](#known-limitations)

## Project Overview

The source is a historical clickstream from GLAMIRA, an online jewelry retailer: page views, product configuration, cart activity and checkouts, stored as nested BSON documents. The pipeline profiles and pseudonymizes the data on a local machine, transforms it with PySpark on Dataproc Serverless, and serves dimensional tables and SQL views from BigQuery.

## Business Problem and Objectives

Raw event documents cannot answer routine questions about shopping behavior: they are large, nested, inconsistently formatted and contain personal identifiers. The project set out to:

1. Make event volume, shopping stages, products and markets queryable in SQL.
2. Keep raw personal identifiers out of the analytics pipeline and the warehouse.
3. Account for every source event, and make data problems visible instead of hiding them.

## Key Results

| Metric | v1 result |
|---|---:|
| Processed events, reconciled from source to Silver and Gold | 41,432,473 |
| Event types | 27 |
| Unique valid IP mappings | 3,239,627 |
| Events with a full geolocation match | 98.83% |
| Cart item records | 822,438 |
| Successful checkout events | 26,079 |
| Distinct order keys | 26,031 |
| Checkout item lines | 35,065 |
| Distinct products in sales | 5,830 |
| BigQuery Gold tables / SQL views | 7 / 6 |
| Distinct product IDs found in seven product event types (v2) | 19,417 |
| Products given a 2020 page name in `dim_product` | 19,031 of 19,557 |
| Products with SKU and image URL from archived pages (8,412 also have a category) | 8,435 of 19,557 |
| Order keys with more than shipping-label fees or vouchers | 25,152 of 26,031 |

These units are not interchangeable:

- An **event** is one logged action. One person can generate many, and this project does not report a user count.
- A **checkout event** is one logged `checkout_success` action.
- An **order key** is a pseudonymized order identifier, not a verified financial transaction.
- An **item line** is one product line within a checkout event.

## End-to-End Data Architecture

```mermaid
flowchart TB
    subgraph LOCAL["Local preparation (private machine)"]
        A["BSON archive<br/>33.53 GB"] --> B["Profile + geolocate<br/>glamira_profile.py"]
        G["Offline IP2Location DB"] --> B
        A --> C["Typed Parquet + HMAC keys<br/>glamira_to_parquet.py"]
        B -->|"IP mapping"| C
        C --> D["Nested payload audit<br/>glamira_audit_nested.py"]
        D -.->|"manual review"| E["Minimize + flatten carts<br/>glamira_cloud_ready.py"]
        C --> E
        C --> M["Recover price/currency text<br/>glamira_money_patch.py"]
        E -->|"manifest check"| M
    end
    subgraph GCP["Google Cloud (private, us-central1)"]
        F["GCS Bronze<br/>5 Parquet inputs"] --> S["Dataproc Serverless<br/>PySpark ETL + quality gates"]
        S --> SV["GCS Silver<br/>events, cart_items"]
        SV --> GD["GCS Gold<br/>2 facts, 5 dimensions,<br/>quality report"]
        GD --> BQ["BigQuery<br/>7 native tables"]
        BQ --> V["6 SQL views"]
        V --> L["Looker Studio<br/>dashboard"]
    end
    E --> F
    M --> F
    subgraph MDB["MongoDB reconciliation (private VM, raw data)"]
        RB["Private raw bucket"] --> MG["MongoDB 8.0<br/>41,432,473 documents"]
        MG --> IPL["ip_locations collection + file<br/>process_ip_locations.py"]
    end
    A --> RB
    subgraph V2["Product enrichment v2"]
        X["Extract product IDs + page URLs<br/>extract_candidates.py"] --> K["dim_product v2<br/>build_dim_product.py"]
        X --> AR["Read archived product pages<br/>collect_archive.py (Common Crawl)"]
        AR --> K
        X -.->|"needs site permission"| W["Crawl product pages<br/>crawl_products.py"]
        W -.-> K
    end
    A --> X
    E -->|"v1 product keys"| K
    K --> BQ2["BigQuery v2 dataset<br/>1 table, 7 views"]
    K --> BQ3["BigQuery v3 dataset<br/>1 table, 5 views"]
    BQ3 --> L
```

Solid lines have run. Dashed lines are implemented and tested, but the full website crawl has not run. The dashboard reads the v1 and v3 datasets; v2 is kept for reference.

## Technology Stack

| Area | Tools |
|---|---|
| Local ingestion and preparation | Python, PyMongo (`bson`), PyArrow, SQLite, IP2Location |
| Storage and processing | Google Cloud Storage, Dataproc Serverless, PySpark 3.5 |
| Warehouse and reporting | BigQuery, SQL, Looker Studio |
| Testing and CI | pytest, DuckDB, Ruff, ShellCheck, GitHub Actions |

## Bronze, Silver and Gold Layers

| Layer | Contents |
|---|---|
| **Bronze** | Five pseudonymized Parquet inputs: events, IP geolocation, cart items, and two small tables of recovered price and currency text |
| **Silver** | Enriched events, partitioned by date, and enriched cart items. Timestamps are UTC; recognized price formats are parsed to `DECIMAL(20,2)`; unmatched rows are kept and labeled |
| **Gold** | Two fact tables, five dimensions and a JSON quality report |

## ETL Pipeline Design

1. **Profile and geolocate.** BSON documents are streamed directly out of the `tar.gz` with bounded memory. Distinct IPs are held in on-disk SQLite and looked up in an offline database. The full pass covered 41.4M documents in under 10 minutes on one machine.
2. **Stage and pseudonymize.** Records become typed Parquet. User, device, IP and order identifiers are replaced with domain-separated HMAC-SHA256 keys. Raw user agents, URLs, search text, e-mail addresses and option labels are dropped before upload.
3. **Bronze to Silver.** Spark verifies input counts, checks that lookup keys are non-null and unique, then left-joins geolocation and price text.
4. **Silver to Gold.** Checkout cart lines are joined to their checkout event to form `fact_sales`. All events are aggregated into `daily_events` and reconciled to the source total.
5. **Publish.** The quality report is written last. The BigQuery load script checks it before creating a new dataset.

Every run writes to its own prefix and refuses to start if that prefix already exists.

### MongoDB cross-check

The raw export was also imported into MongoDB on a private VM, as the course brief requires. This gave an independent check of v1: total documents, all 27 event-type counts, 3,239,627 unique valid IPs and every geolocation status count are identical ([evidence](docs/evidence/mongodb_summary.json)). The VM accepts SSH only through Identity-Aware Proxy, and MongoDB listens on localhost with authentication. The analytics pipeline does not depend on it.

### Product enrichment (v2)

The v1 product dimension holds IDs only. Version 2 adds attributes without changing v1:

1. **Extract.** All 41.4M raw events are rescanned in parallel (about one minute on a laptop) to find every product ID and the product pages it was seen on. Query strings are dropped.
2. **Derive.** The page name recorded in 2020 gives 19,031 products (97.3%) a readable name, and 14,119 a product category. English storefronts are preferred, then any other storefront. Ambiguous names are left empty.
3. **Collect.** `collect_archive.py` reads GLAMIRA product pages that Common Crawl, a public web archive, captured around the event period. It finds pages with a binary search over the archive's index files and reads only the byte ranges it needs. It covers 8,435 of 19,557 products (43.1%) and 3,336 of the 5,830 sold products (57.2%), with name, SKU and image URL; 23 of them have no category. Sold products come first, and a SQLite checkpoint makes runs resumable.
4. **Crawl (not run in full).** A separate crawler for the live website checks robots.txt, limits its rate, backs off and resumes.
5. **Verify.** Both collectors accept a page only if the page itself states the product ID. The result has one row per v1 product, and joining it keeps all 35,065 sales lines.

A five-product crawl trial succeeded, but the main store then returned a bot challenge. The crawler stops in that case instead of working around it, so the `current_*` website columns stay empty until access is authorized. The archive collector sends no request to GLAMIRA. The enriched dimension is loaded in BigQuery as `glamira_products_v3`, and every row matches the local build. Five views in v3 ([SQL](sql/04_dashboard_views_v3.sql)) prefer archived product facts, fall back to the 2020 page name, and state the source of each value. With them, checkout lines of unknown category drop from 11,904 to 7,881 (of 35,065), and 6,001 of those belong to zero-price items. The dashboard uses these views. The earlier `glamira_products_v2` dataset and the v1 dataset are unchanged. Details are in the [requirement check](docs/project5_requirements.md).

## Data Warehouse and Dimensional Modeling

```mermaid
erDiagram
    DIM_DATE ||--o{ FACT_SALES : event_date
    DIM_STORE |o--o{ FACT_SALES : store_id
    DIM_COUNTRY |o--o{ FACT_SALES : country_code
    DIM_PRODUCT |o--o{ FACT_SALES : product_id
    DIM_DATE ||--o{ DAILY_EVENTS : event_date
    DIM_STORE |o--o{ DAILY_EVENTS : store_id
    DIM_COUNTRY |o--o{ DAILY_EVENTS : country_code
    DIM_EVENT_TYPE |o--o{ DAILY_EVENTS : event_type

    FACT_SALES {
        string event_id PK
        long line_number PK
        string order_key
        date event_date
        string store_id
        string country_code
        string product_id
        long quantity_raw
        decimal listed_price_amount
        string currency_code
        string price_parse_status
        string currency_mapping_status
    }
    DAILY_EVENTS {
        date event_date
        string event_type
        string store_id
        string country_code
        long event_count
    }
```

| Table | Grain |
|---|---|
| `fact_sales` | One row per successful checkout event and cart line |
| `daily_events` | One row per date, event type, store and country |
| `dim_date`, `dim_store`, `dim_product`, `dim_country`, `dim_event_type` | One row per observed natural key; the source has no product or store master data |

Column definitions are in the [data dictionary](docs/data_dictionary.md). This is a logical fact constellation. Relationships are not enforced by BigQuery, and some fact keys can be null. The two facts have different grains, so aggregate each one before combining them.

## Data Quality and Validation

A failed gate stops the job. Outputs already written stay under that run's prefix without a completion report, and the BigQuery load script refuses to load them.

| Gate | v1 result |
|---|---|
| Row count of each Bronze input | 41,432,473 · 3,239,627 · 822,438 · 187,901 · 35,065 |
| Join keys non-null and unique; no orphan price rows or checkout lines | Passed |
| Silver events = source events | 41,432,473 |
| Sum of `daily_events.event_count` = source events | 41,432,473 |
| `fact_sales` rows = checkout cart lines, unique on grain | 35,065 |

Conditions that are measured and labeled rather than hidden:

| Condition | Count |
|---|---:|
| Event geolocation: full / partial match | 40,945,783 / 20,969 |
| Event geolocation: not found / IPv6 unsupported / non-public IP / invalid IP | 455,806 / 3,806 / 6,103 / 6 |
| Checkout line price: parsed / ambiguous separator / missing | 35,058 / 5 / 2 |
| Checkout line currency: mapped / ambiguous symbol / missing or rejected | 24,620 / 9,315 / 1,130 |

These gates show that no event rows were lost or duplicated in aggregate. They do not prove that every source field is correct.

### Finding: the top-ranked "product" is a fee

Checking the top sellers against their 2020 page names and listed prices showed that checkout lines mix different kinds of items. Each product is classified only from recorded evidence:

| Item type | Evidence | Products | Item lines | Share |
|---|---|---:|---:|---:|
| `priced_item` | A listed price above 0 on at least one line | 5,731 | 28,162 | 80.31% |
| `zero_price_item` | Every parsed price is 0 | 96 | 6,004 | 17.12% |
| `shipping_label_fee` | Page name `shipping-label-fee` (product 103896) | 1 | 888 | 2.53% |
| `voucher` | Voucher page names | 2 | 11 | 0.03% |
| `unknown_price` | No price could be parsed on any line | 0 | 0 | 0% |

- **Fees and vouchers are not merchandise.** Product 103896 ranks first in the v1 view with 872 order keys, and 869 order keys contain nothing else.
- **Zero-price items are kept separate, not excluded.** They could be gifts, accessories or parts of a set; the data does not say which.
- **Seven individual lines have no parsed price.** Their products have other priced or zero-price lines, so no product is `unknown_price` in this dataset.

`vw_top_merchandise` ranks products without fees and vouchers, and labels the item type of each row. `vw_top_priced_items` ranks priced items only. `fact_sales` and the v1 views are unchanged.

### Warehouse verification

The nine v1 and v2 reporting views and the four item-type views were recomputed from their base tables in BigQuery and matched. The `fact_sales` key is unique, and no fact row has a non-null key missing from its dimension ([evidence](docs/evidence/bigquery_verification.json)).

### Where the numbers come from

- **Committed manifests** in [`docs/evidence/`](docs/evidence/) back the event, event-type, IP, geolocation, cart and checkout-line counts. They contain aggregates only.
- **v1 run output and BigQuery results** are the source for distinct order keys, distinct products, rankings, price-parsing status and the Silver/Gold reconciliation. That output is summarized in the [technical report](docs/technical_report.docx); the raw logs are not published.
- **Tests** use synthetic rows and check code behavior. They did not produce any metric above.

## Analytics Dashboard

The private Looker Studio dashboard has three pages. The first two static screenshots were taken on 2026-12-23 and the third on 2026-12-22. Their printed figures match the BigQuery views.

**Executive Overview**

![Executive Overview: 41,432,473 events, 26,031 distinct orders, 5,830 products and 35,065 checkout item lines, with the daily order trend, event volume by type, shopping funnel by event count, and top 10 priced products and countries](docs/images/01_executive_overview.png)

**Product Analytics**

![Product Analytics: checkout lines by category led by rings with 19,703, the top 10 products with a positive list price led by GLAMIRA Ring Gratia with 651 orders, and product name coverage by source, with 58.49% of lines from Common Crawl](docs/images/02_product_analytics.png)

**Geographic Analytics**

![Geographic Analytics: a map and a bar chart of the top 10 countries by distinct orders, led by Germany with 4,901, the United Kingdom with 2,760 and France with 1,800](docs/images/03_geographic_analytics.png)

How to read it:

- **"Distinct Orders"** means distinct order keys, and funnel percentages are relative to product detail views.
- **The product ranking** uses `vw_top_priced_items`: products with a listed price above 0 on at least one line. Fees, vouchers and zero-price items are excluded.
- **`quotation`** (product 97507) may be a custom quote. Its catalog status is not verified, so it is kept and noted.
- **Categories** group necklaces with pendants. Shipping-label fees and vouchers have their own rows, so the lines still add up to 35,065.
- **`unknown`** category means neither the archived page nor the 2020 page name gives a product type. Zero-price items are 6,001 of these 7,881 lines.
- **Name coverage** shows the best source for each product: `common_crawl` is an archived page that states the product ID, `historical_url` is the page name in the 2020 events, and `id_only` means no name was found.

## Business Insights

| Stage | Events | Ratio to previous stage | Ratio to product views |
|---|---:|---:|---:|
| Product detail view | 10,944,427 | | 100% |
| Add to cart | 187,901 | 1.72% | 1.72% |
| Checkout | 88,540 | 47.12% | 0.81% |
| Checkout success | 26,079 | 29.45% | 0.24% |

These are ratios of **event counts, not user conversion rates**. Events are not linked into ordered sessions, and one person can view many products.

| Observation | Hypothesis or question to test |
|---|---|
| Listing views, product views and option selections make up 74.94% of events | Shoppers may compare many products and configurations before acting. Session-level data is needed to separate interest from friction |
| The largest drop in event volume is between product view and add to cart | Repeated views per shopper could explain much of it; measure per session before drawing UX conclusions |
| Checkout-success events are 29.45% of checkout events | Repeated `checkout` events or real abandonment could both cause this |
| Germany has the most distinct order keys (4,901), followed by the United Kingdom (2,760) and France (1,800) | Compare with traffic by country before treating this as market strength. Country is inferred from IP, not shipping address |
| The top "product", 103896 with 872 order keys, is a shipping-label fee. The best-selling jewelry item is `glamira-ring-gratia` (90736) with 651 | Fees may be for returns or resizing. Use `vw_top_merchandise` to rank products without them |
| 96 products have a listed price of 0 on every parsed line and account for 6,004 of 35,065 item lines (17%) | They may be gifts, accessories or parts of a set. Catalog data is needed before including or excluding them |
| Daily order keys are generally higher from late April through early June than in early April | Seasonality, promotions or tracking changes are possible causes; the data does not identify one |

The drop on June 4 is not a trend: the data ends at 10:21 UTC that day.

## Repository Structure

```
src/local_prep/    streaming profiling, Parquet staging, pseudonymization, price recovery
src/spark/         Bronze → Silver → Gold PySpark job
src/product_catalog/ product extraction, archive collector, crawler and dim_product
src/mongodb/       IP geolocation, exploration and quality checks in MongoDB
sql/               validation queries, reporting views (v1) and product views (v2, v3)
scripts/gcp/       guarded upload, submit, load and dry-run scripts
scripts/vm/        guarded raw upload and private MongoDB VM setup
tests/             unit, local Spark and deployment-safeguard tests
docs/              data dictionary, requirement check, runbook, report, evidence and dashboard images
config/            configuration templates (placeholders only)
```

## Setup and Reproduction

**Tests** need no source data or cloud account. Use Python 3.12 and Java 17, as in CI.

```bash
python3.12 -m venv .venv && source .venv/bin/activate
make install-dev
make check    # Ruff, Bash syntax and 140 tests
```

The tests use hand-written synthetic rows. They cover BSON parsing, IP classification, price parsing, product extraction, archive lookup and parsing, crawler retry, checkpoint and access rules, the product dimension, the reporting views (run in DuckDB), a small end-to-end Spark run, the publish check, and the deployment safeguards with stubbed `gcloud`, `bq` and `gh` commands.

**The full pipeline** requires the private source data and your own Google Cloud project; see the [runbook](docs/runbook.md). Billable steps stop unless `CONFIRM_COST=yes` is set. The published metrics cannot be reproduced without the source data.

## Engineering Decisions and Trade-offs

| Decision | Reason | Trade-off |
|---|---|---|
| Prepare and pseudonymize locally | Raw identifiers never enter the Spark pipeline or BigQuery | Bound to one machine; not incrementally scheduled |
| Left joins with uniqueness checks | Keep events that lack enrichment without multiplying rows | Extra Spark actions per run |
| Label ambiguous currency (`$`, `kr`, `£`) instead of guessing from country | Avoids false precision | 30% of checkout lines have no ISO currency code, including missing values |
| Pin expected row counts to the v1 snapshot | Strong reconciliation for a fixed historical dataset | A recurring pipeline would need per-run manifests |
| Refuse to overwrite a run | Published results stay reproducible | A failed run needs a new run ID |

## Known Limitations

- **Revenue is not reported.** Prices are listed prices. Of 35,065 item lines, 9,315 have an ambiguous currency symbol and 1,130 have a missing or rejected currency. It is not verified whether a price is per unit or per line, and no FX conversion was applied.
- **The funnel is event-based.** It does not follow individual users or sessions.
- **Order semantics are open.** There are 48 more checkout-success events than distinct order keys. This is not proof of duplicates.
- **Event ID uniqueness is only partly gated.** It is enforced for add-to-cart and checkout-success events, which are used in joins, but not for all 41.4M events.
- **The v1 product ranking includes fees.** `vw_top_products` ranks all checkout lines. The dashboard uses the v3 view of priced items instead, but what the zero-price items are is still unknown.
- **Product data is partial.** SKU and image exist for 43.1% of products, because the archive does not hold every page. Captures run from November 2019 to December 2020, and 24% fall inside the event period. Of those, 71.6% come from English pages; other names and categories are in the storefront's language. There are no current website attributes.
- **Raw data is stored in one restricted place in the cloud.** The course's MongoDB step required uploading the raw archive, which contains IP and e-mail addresses, to a private bucket and VM. Both should be deleted when no longer needed.
- **The final day is incomplete**, ending at 10:21 UTC.
- **This is a one-time batch.** Expected counts are pinned to the v1 snapshot, and there is no scheduling or monitoring.

## Future Improvements

1. Build an ordered, session-level funnel.
2. Define deduplication rules at the order grain and resolve the 48-event gap.
3. Confirm currency, price and quantity semantics before calculating revenue.
4. Add orchestration, incremental loads with late-arrival handling, per-run manifests, monitoring and cost controls.
5. Fill the remaining product attributes through an authorized source, and add transaction data.

## Data Handling

The source data belongs to its provider and is not included, nor are the IP2Location database, HMAC key or real cloud configuration. Pseudonymized data is still linkable and is **not anonymous**; source event IDs are retained for joins, so the bucket, dataset and any dashboard stay private.

## Acknowledgements

Built as Project 5 of the UniGap Data Engineering program (K28). AI assistants (ChatGPT and Claude) helped with code, SQL, tests, review and documentation. The v1 results come from the author's own local and Google Cloud runs.
