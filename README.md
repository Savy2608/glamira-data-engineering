# GLAMIRA E-commerce Data Engineering Pipeline

A batch pipeline on Google Cloud that turns a 33.53 GB MongoDB BSON export (41.4 million e-commerce events) into a reconciled Bronze → Silver → Gold warehouse in BigQuery.

**Stack:** Python · PyArrow · PySpark 3.5 · Dataproc Serverless · Cloud Storage · BigQuery · SQL · pytest · GitHub Actions

**Author:** Vy Ngo · **Data window:** 2020-04-01 to 2020-06-04 (UTC) · **Status:** batch `v1` completed; educational project, not a production service

## Results at a glance

| Metric | v1 result |
|---|---:|
| BSON source processed | 33.53 GB |
| Events reconciled from source to Silver and Gold | 41,432,473 |
| Unique valid IP keys looked up offline | 3,239,627 |
| Events with a full geolocation match | 98.83% |
| Successful checkout events | 26,079 |
| Distinct order keys | 26,031 |
| Checkout item rows (`fact_sales`) | 35,065 |
| Distinct products in sales | 5,830 |
| BigQuery Gold tables / SQL reporting views | 7 / 6 |
| Automated tests (synthetic data, no cloud access) | 46 |

[Where these numbers come from](#evidence).

## What this project demonstrates

- **Memory-bounded ingestion.** BSON documents are streamed directly out of the `tar.gz`; distinct IPs are tracked in on-disk SQLite. The full profiling pass covered 41.4M documents in under 10 minutes on one local machine.
- **Privacy before upload.** User, device, IP and order identifiers are replaced locally with domain-separated HMAC-SHA256 keys. Raw user agents, URLs, search text, e-mail addresses and option labels never leave the machine.
- **Joins that cannot silently multiply rows.** Lookup keys are checked for nulls and duplicates before each enrichment join, orphan rows are rejected, and row counts are compared after writing.
- **Versioned runs.** Each run writes to its own prefix and refuses to start if that prefix exists. The quality report is written last and marks the run as complete.
- **Metrics that state their limits.** Revenue is not reported, because price and currency semantics could not be verified.

## Architecture

```mermaid
flowchart LR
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
        BQ --> V["6 SQL views<br/>for Looker Studio"]
    end
    E --> F
    M --> F
```

| Layer | What happens |
|---|---|
| **Bronze** | Five pseudonymized Parquet inputs: events, IP geolocation, cart items, and two small tables of recovered price/currency text |
| **Silver** | Events left-joined to geolocation and price text, so unmatched events are kept and labeled. Unix seconds become UTC timestamps; events are partitioned by date. Recognized price formats are parsed to `DECIMAL(20,2)` |
| **Gold** | Two fact tables, five natural-key dimensions and a JSON quality report |
| **Serving** | Native BigQuery tables and six views: KPIs, daily trend, customer behavior, shopping funnel, top products, top countries |

## Data model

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

Relationships are logical, not enforced by BigQuery, and some fact keys can be null. The two facts have different grains, so aggregate each one before combining them.

## Data quality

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

## Findings

| Stage | Events | Ratio to previous stage |
|---|---:|---:|
| Product detail view | 10,944,427 | |
| Add to cart | 187,901 | 1.72% |
| Checkout | 88,540 | 47.12% |
| Checkout success | 26,079 | 29.45% |

- **These are ratios of event counts, not customer conversion rates.** Events are not yet linked into ordered sessions.
- **Browsing dominates.** Listing pages, product pages and option selection account for 74.94% of all events.
- **Germany (4,901), the United Kingdom (2,760) and France (1,800)** have the most distinct order keys. Country is derived from IP address, not shipping address.
- **The last day is partial.** The data ends at 10:21 UTC on 2020-06-04, so that day's drop is not a trend.
- **Open question:** there are 48 more checkout-success events than distinct order keys. This is recorded for investigation, not assumed to be duplication.

## Engineering decisions

| Decision | Reason | Trade-off |
|---|---|---|
| Prepare and pseudonymize locally | Raw identifiers never reach the cloud | Bound to one machine; not incrementally scheduled |
| Left joins with uniqueness checks | Keep events that lack enrichment without multiplying rows | Extra Spark actions per run |
| Label ambiguous currency (`$`, `kr`, `£`) instead of guessing from country | Avoids false precision | 30% of checkout lines have no ISO currency code, including missing values |
| Pin expected row counts to the v1 snapshot | Strong reconciliation for a fixed historical dataset | A recurring pipeline would need per-run manifests |
| Refuse to overwrite a run | Published results stay reproducible | A failed run needs a new run ID |

## Run the tests

No source data or cloud account is needed. Use Python 3.12 and Java 17 (the CI configuration).

```bash
python3.12 -m venv .venv && source .venv/bin/activate
make install-dev
make check    # Ruff, Bash syntax and 46 tests
```

The tests cover BSON parsing, IP classification, price parsing, a small end-to-end Spark run on hand-written rows, and the deployment scripts' safeguards using stubbed `gcloud`, `bq` and `gh` commands. They do not contact Google Cloud.

Full pipeline instructions are in the [runbook](docs/runbook.md). Cloud steps are billable and need an explicit `CONFIRM_COST=yes`.

## Repository layout

```
src/local_prep/    streaming profiling, Parquet staging, pseudonymization, price recovery
src/spark/         Bronze → Silver → Gold PySpark job
sql/               validation queries and the six reporting views
scripts/gcp/       guarded upload, submit, load and dry-run scripts
tests/             unit, local Spark and deployment-safeguard tests
docs/              runbook, technical report, review notes, aggregate evidence
```

## Evidence

- **Committed manifests** in [`docs/evidence/`](docs/evidence/) back the event, event-type, IP, geolocation, cart and checkout-line counts. They contain aggregates only.
- **v1 run output and BigQuery results** are the source for distinct order keys, distinct products, rankings, price-parsing status and the Silver/Gold reconciliation. That output is summarized in the [technical report](docs/technical_report.docx); the raw logs are not published.
- **Tests** use synthetic rows and check code behavior. They did not produce any metric above.

## Limitations and next steps

1. Build an ordered, session-level funnel.
2. Resolve the 48-event gap by defining deduplication at the order grain.
3. Confirm currency, unit-versus-line price and quantity semantics before calculating revenue.
4. Add orchestration, incremental loads with late-arrival handling, monitoring and cost controls.
5. Add product catalog and transaction sources.

## Data handling

The source data belongs to its provider and is not included, nor are the IP2Location database, HMAC key or real cloud configuration. Pseudonymized data is still linkable and is **not anonymous**; source event IDs are retained for joins, so the bucket, dataset and any dashboard stay private.

## Acknowledgements

Built as Project 5 of the UniGap Data Engineering program (K28). AI assistants (ChatGPT and Claude) helped with code, SQL, tests, review and documentation. The v1 results come from the author's own local and Google Cloud runs.
