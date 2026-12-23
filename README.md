# GLAMIRA E-commerce Data Engineering Pipeline

A batch pipeline on Google Cloud that turns a 33.53 GB MongoDB export (41.4 million e-commerce events) into a reconciled Bronze → Silver → Gold warehouse in BigQuery, with a Looker Studio dashboard.

**Author:** Vy Ngo · **Data period:** April 1 – June 4, 2020 (UTC) · **Status:** completed batch; educational project, not a production service

**The problem:** the raw events of an online jewelry retailer are large, nested and inconsistent, and they contain personal identifiers. The goal was to make them queryable in SQL, keep raw identifiers out of the warehouse, and account for every source event.

## Architecture

```mermaid
flowchart LR
    A["MongoDB export<br/>33.53 GB BSON"] --> B["Local Python<br/>geolocate IPs,<br/>pseudonymize"]
    B --> C["GCS Bronze<br/>Parquet"]
    C --> D["Dataproc<br/>PySpark ETL +<br/>quality gates"]
    D --> E["GCS<br/>Silver + Gold"]
    E --> F["BigQuery<br/>tables + views"]
    F --> G["Looker<br/>Studio"]
    A --> P["Product IDs<br/>and page names"]
    W["Common Crawl<br/>product pages"] --> Q["Enriched<br/>dim_product"]
    P --> Q
    Q --> F
```

The export was also loaded into MongoDB on a private VM; its counts match the pipeline. See the [detailed diagram and processing steps](docs/pipeline_details.md#detailed-architecture).

**Stack:** Python · PySpark · Google Cloud Storage · Dataproc Serverless · BigQuery · MongoDB · Looker Studio · pytest · GitHub Actions

## Key Results

| Metric | Result |
|---|---:|
| Events reconciled from source to Silver and Gold | 41,432,473 |
| Unique valid IPs geolocated | 3,239,627 |
| Events with a full geolocation match | 98.83% |
| Distinct order keys | 26,031 |
| Checkout item lines | 35,065 |
| Distinct products sold | 5,830 |
| Products with a readable name from 2020 page URLs | 19,031 of 19,557 |
| Products with SKU and image URL from archived pages | 8,435 of 19,557 |

Order keys are pseudonymized identifiers, not verified transactions. The [evidence files](docs/evidence/) hold aggregate counts only.

## Dashboard

![Executive Overview: 41,432,473 events, 26,031 distinct orders, 5,830 products and 35,065 checkout item lines, with the daily order trend, event volume by type, shopping funnel by event count, and top 10 priced products and countries](docs/images/01_executive_overview.png)

| Product Analytics | Geographic Analytics |
|---|---|
| ![Product Analytics: checkout lines by category led by rings with 19,703, the top 10 products with a positive list price led by GLAMIRA Ring Gratia with 651 orders, and product name coverage by source, with 58.49% of lines from Common Crawl](docs/images/02_product_analytics.png) | ![Geographic Analytics: a map and a bar chart of the top 10 countries by distinct orders, led by Germany with 4,901, the United Kingdom with 2,760 and France with 1,800](docs/images/03_geographic_analytics.png) |

The dashboard is private; these are static screenshots. [How to read the figures](docs/pipeline_details.md#reading-the-dashboard)

**What the data shows**

- **The top-ranked "product" was a shipping-label fee.** Comparing sales with page names and prices exposed it. The ranking now covers priced items only, led by GLAMIRA Ring Gratia with 651 orders.
- **The largest drop in event volume is from product view to add to cart** (1.72%). This is a ratio of event counts, not a user conversion rate.
- **Germany has the most orders** (4,901), followed by the United Kingdom (2,760) and France (1,800). Country is inferred from IP.

## Data Model

Two fact tables share conformed dimensions. `fact_sales` has one row per checkout event and cart line; `daily_events` has one row per date, event type, store and country.

```mermaid
flowchart LR
    DD["dim_date"] --- FS[["fact_sales<br/>35,065 rows"]]
    DS["dim_store"] --- FS
    DC["dim_country"] --- FS
    FS --- DP["dim_product"]
    DD --- DE[["daily_events<br/>sums to 41,432,473"]]
    DS --- DE
    DC --- DE
    DE --- DT["dim_event_type"]
```

Columns and keys are in the [data dictionary](docs/data_dictionary.md).

## Engineering Highlights

- **Quality gates stop the job.** Row counts, key uniqueness and orphan checks must pass, and BigQuery loads only a run with a complete quality report.
- **Privacy by design.** User, device, IP and order identifiers become HMAC-SHA256 keys before the analytics upload.
- **No silent guessing.** Ambiguous currencies, unmatched IPs and missing product names are labeled, not filled in.
- **Responsible collection.** The live site blocks bots, so the crawler stops. Product facts come from a public web archive and must state the matching product ID.
- **Tested and cost-guarded.** 140 tests on synthetic data run in CI, and billable scripts need `CONFIRM_COST=yes`.

## Run the Tests

Requires Python 3.12 and Java 17. No source data or cloud account is needed.

```bash
python3.12 -m venv .venv && source .venv/bin/activate
make install-dev
make check
```

The full pipeline needs the private source data and your own Google Cloud project; see the [runbook](docs/runbook.md).

## Limitations

- **No revenue.** Currency and price meaning are not fully verified.
- **No session funnel.** Events are not linked into user sessions.
- **Partial product data.** SKU and image cover 43.1% of products.
- **One-time batch.** There is no scheduling, incremental load or monitoring yet.

All limitations and trade-offs are in the [pipeline details](docs/pipeline_details.md#known-limitations).

## Documentation

| Document | Content |
|---|---|
| [Pipeline details](docs/pipeline_details.md) | Full architecture, processing steps, quality results, trade-offs |
| [Data dictionary](docs/data_dictionary.md) | Tables, columns, keys and rules |
| [Runbook](docs/runbook.md) | Setup and execution |
| [Requirement check](docs/project5_requirements.md) | Course requirements with evidence and gaps |
| [Technical report](docs/technical_report.docx) | Project report |

Code: [`src/`](src/) (pipeline), [`sql/`](sql/) (checks and views), [`scripts/`](scripts/) (cloud and VM), [`tests/`](tests/).

## Data and Acknowledgements

The source data is not included. Pseudonymized data is still linkable and is **not anonymous**, so the bucket, datasets and dashboard stay private. The course's MongoDB step also required a raw copy in a private bucket and VM, to be deleted when no longer needed.

Built as Project 5 of the UniGap Data Engineering program (K28). AI assistants (ChatGPT and Claude) helped with code, SQL, tests, review and documentation. The v1 results come from the author's own local and Google Cloud runs.
