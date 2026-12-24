# GLAMIRA E-commerce Data Pipeline

[![CI](https://github.com/Savy2608/glamira-data-engineering/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Savy2608/glamira-data-engineering/actions/workflows/ci.yml)

A PySpark batch pipeline on Google Cloud that turns **41.4 million events** from a MongoDB export into BigQuery tables and a Looker Studio dashboard.

**Stack:** Python · PySpark · Dataproc · Cloud Storage · BigQuery · MongoDB · Looker Studio · GitHub Actions

## Architecture

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 25, "rankSpacing": 28}}}%%
flowchart LR
    A["MongoDB export<br/>33.53 GB"] --> B["Local Python<br/>geolocate,<br/>pseudonymize"]
    B --> C["Bronze<br/>Parquet on GCS"]
    C --> D["PySpark ETL<br/>on Dataproc"]
    D --> E["Silver + Gold<br/>Parquet on GCS"]
    E --> F["BigQuery<br/>tables + views"]
    F --> G["Looker Studio<br/>dashboard"]
    A -- "product IDs,<br/>page names" --> Q["Enriched<br/>dim_product"]
    W["Common Crawl<br/>product pages"] --> Q
    Q --> F
    G ~~~ space[" "]

    classDef source fill:#e2e8f0,stroke:#64748b,color:#0f172a
    classDef process fill:#dbeafe,stroke:#2563eb,color:#0f172a
    classDef storage fill:#fef3c7,stroke:#d97706,color:#0f172a
    classDef serving fill:#dcfce7,stroke:#16a34a,color:#0f172a
    class A,W source
    class B,D,Q process
    class C,E storage
    class F,G serving
    style space fill:none,stroke:none
```

| Events | Order keys | Checkout lines | Products at checkout |
| :---: | :---: | :---: | :---: |
| **41,432,473** | **26,031** | **35,065** | **5,830** |

## Dashboard

**The top-selling "product" was a shipping fee.** Product `103896` led the first ranking with 872 order keys, until its page name showed it was a shipping-label fee. The ranking now leaves out fees and vouchers and requires a positive list price. GLAMIRA Ring Gratia leads with 651.

[![Product Analytics: checkout lines by category, the top 10 priced products led by GLAMIRA Ring Gratia with 651 orders, and product information coverage by source](docs/images/02_product_analytics.png)](docs/images/02_product_analytics.png)

More pages: [Executive overview](docs/images/01_executive_overview.png) · [Geographic analytics](docs/images/03_geographic_analytics.png) · [How to read the figures](docs/pipeline_details.md#reading-the-dashboard)

## Engineering highlights

- **Reconciled end to end.** The source count matches the Silver rows and the sum of the Gold daily counts. Failed quality checks stop the job before the BigQuery load. [Evidence](docs/evidence/)
- **Dimensional model.** `fact_sales` has one row per checkout event and cart line, and shares date, store and country dimensions with `daily_events`. [Data model](docs/pipeline_details.md#data-warehouse-and-dimensional-modeling)
- **Pseudonymized before analytics.** User, device, IP and order identifiers become HMAC-SHA256 keys. They remain linkable, so the data stays private.
- **Tested in CI.** 139 tests run on synthetic data, without a cloud account.

## Run the tests

Requires Python 3.12 and Java 17.

```bash
python3.12 -m venv .venv && source .venv/bin/activate
make install-dev
make check
```

## Limitations

- **No revenue.** Currency and price meaning are unverified, and an order key does not confirm payment.
- **Partial product data.** Archived pages supplied SKUs and image URLs for 8,435 of 19,557 products (43.1%).
- **One-time batch.** There is no scheduling or incremental load. [All limitations](docs/pipeline_details.md#known-limitations)

## Documentation

[Pipeline details](docs/pipeline_details.md) · [Data dictionary](docs/data_dictionary.md) · [Runbook](docs/runbook.md) · [Course requirements](docs/project5_requirements.md) · [Technical report](docs/technical_report.docx)

---

**Vy Ngo** · UniGap Data Engineering (K28), Project 5 · Data from April 1 to June 4, 2020 (UTC). The source data and live dashboard are private. The code is under the [MIT License](LICENSE), which does not cover GLAMIRA's name, data or product content. ChatGPT and Claude assisted with code, SQL, tests, review and documentation.
