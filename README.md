# GLAMIRA E-commerce Data Engineering Pipeline

**End-to-end batch pipeline on Google Cloud that turns a 33.53 GB MongoDB BSON dump of 41.4 million e-commerce events into a validated Bronze → Silver → Gold warehouse in BigQuery, with SQL views designed for Looker Studio reporting.**

`Python` · `PyArrow` · `PySpark 3.5` · `Dataproc Serverless` · `Cloud Storage` · `BigQuery` · `Looker Studio` · `IP2Location` · `HMAC-SHA256`

> **Author:** Vy Ngo · **Data window:** 2020-04-01 → 2020-06-04 (UTC, 65 days) · **Status:** batch `v1` completed

---

## Highlights

| | |
|---|---:|
| Raw source (BSON member) | **33,530,129,089 bytes (33.53 GB)** |
| Event rows reconciled, Bronze → Silver | **41,432,473** |
| Event types | **27** |
| Unique valid IP keys geolocated offline | **3,239,627** |
| Events with full geolocation match | **40,945,783 (~98.83%)** |
| Successful checkout events | **26,079** |
| Gold checkout item lines (`fact_sales`) | **35,065** |
| Distinct order keys | **26,031** |
| Distinct products in sales | **5,830** |
| Gold tables / dashboard views | **7 / 6** |

Figures above come from the v1 profiling, ETL quality checks and BigQuery query results (see [Data quality](#data-quality)). An order key is an *observed* pseudonymized identifier, not a verified financial transaction; the funnel compares *event* counts, not unique customers.

---

## Architecture

```mermaid
flowchart LR
    subgraph LOCAL["Local preparation (private machine)"]
        A["BSON archive<br/>33.53 GB"] --> B["Streaming profiler<br/>glamira_profile.py"]
        G["Offline IP2Location DB"] --> B
        B --> C["Typed Parquet staging<br/>glamira_to_parquet.py"]
        C --> D["Nested payload audit<br/>glamira_audit_nested.py"]
        D --> E["Minimize + pseudonymize<br/>glamira_cloud_ready.py"]
        C --> M["Money token patch<br/>glamira_money_patch.py"]
    end
    subgraph GCP["Google Cloud (private, us-central1)"]
        F["GCS Bronze<br/>5 Parquet inputs"] --> S["Dataproc Serverless<br/>PySpark ETL"]
        S --> SV["GCS Silver<br/>events (partitioned by date)<br/>cart_items"]
        SV --> GD["GCS Gold<br/>2 facts + 5 dims<br/>+ quality_report"]
        GD --> BQ["BigQuery<br/>glamira_gold"]
        BQ --> V["6 SQL views"]
        V --> L["Looker Studio dashboard"]
    end
    E --> F
    M --> F
```

**Design decisions**

- **Privacy before upload.** Raw identifiers (user, device, IP, order) are replaced locally with domain-separated HMAC-SHA256 keys. Raw user agents, URLs, free text, e-mail, UTM strings and option labels are dropped. The 32-byte HMAC key stays local. Source event IDs are retained for joins; the money patch uses bounded text filters, not a guarantee that all sensitive values are excluded. The data is *pseudonymized, not anonymous*, so the bucket, dataset and dashboard stay private.
- **Stream, don't load.** The 33.53 GB BSON member is read as length-prefixed documents straight out of the `tar.gz` with bounded memory. Distinct IPs are tracked in on-disk SQLite.
- **Versioned, non-overwriting runs.** Every Spark run writes under `silver/<run_id>/` and `gold/<run_id>/` with `errorifexists`. The job refuses to start if either prefix exists, and writes `quality_report` last, as a completion marker; a partial run is not resumed or overwritten.
- **Fail fast on data contracts.** Row counts, join-key uniqueness, orphan keys and aggregate reconciliation are hard gates. A mismatch aborts the job instead of publishing partial data.
- **No invented semantics.** Prices stay *listed* prices. Ambiguous currency symbols (`$`, `kr`, `£`, `¥`, …) are labeled, not guessed. No FX conversion, and no revenue is reported.

---

## Repository structure

```
glamira-data-engineering/
├── src/
│   ├── local_prep/                 # Local, privacy-preserving preparation (PyArrow)
│   │   ├── glamira_profile.py      #   stream BSON, field/null profiling, offline IP geolocation
│   │   ├── glamira_to_parquet.py   #   typed Parquet staging + HMAC pseudonymization
│   │   ├── glamira_audit_nested.py #   structural audit of nested payloads (no value samples)
│   │   ├── glamira_cloud_ready.py  #   minimize fields, flatten cart lines, build Bronze copy
│   │   └── glamira_money_patch.py  #   recover bounded currency tokens / price strings
│   └── spark/
│       └── glamira_spark_etl.py    # Bronze → Silver → Gold on Dataproc Serverless
├── sql/
│   ├── 01_validation_and_analytics.sql   # read-only KPI, funnel, ranking and quality queries
│   └── 02_dashboard_views.sql            # templates for the six Looker Studio views
├── scripts/gcp/                    # guarded deployment helpers (billable steps need CONFIRM_COST=yes)
├── config/pipeline.env.example     # placeholders only; real config is git-ignored
├── tests/                          # pytest: parsing helpers + local Spark end-to-end test
├── docs/
│   ├── review_notes.md             # independent offline review
│   ├── evidence/                   # aggregate manifests from the real run (no raw records)
│   └── technical_report.docx
├── .github/workflows/ci.yml        # lint + tests on every push (no cloud access)
├── Makefile · pyproject.toml · requirements-*.txt
```

---

## Implementation

### 1. Local profiling and staging

| Step | Script | What it does |
|---|---|---|
| Profile | `glamira_profile.py` | Streams `dump/countly/summary.bson` from the archive; counts 27 event groups and per-field null/blank/type statistics; classifies IPs (public, private, IPv6-mapped, invalid) and geolocates them with an offline IP2Location database. Full run: 41,432,473 documents in 585.53 s. |
| Stage | `glamira_to_parquet.py` | Writes sharded, schema-stable Parquet; replaces identifiers with HMAC-SHA256 keys; keeps hosts only (no paths or query strings) for the local copy; cross-checks counts against the profiling summary. |
| Audit | `glamira_audit_nested.py` | Reports only path names, types and indicator counts (e-mail-like, IP-like, sensitive key names) for nested JSON, so a human can approve what goes to the cloud. |
| Bronze copy | `glamira_cloud_ready.py` | Validates IDs with allow-list regexes, drops sensitive fields, derives a coarse `device_type`, flattens 822,438 cart lines, pseudonymizes order IDs. 132.74 s. |
| Money patch | `glamira_money_patch.py` | Recovers 187,901 add-to-cart and 35,065 checkout-line currency tokens and price strings *as text*, without guessing decimal separators. |

### 2. Bronze → Silver (PySpark)

- Reads the five Bronze inputs and asserts the expected row count for each.
- Asserts that lookup keys are non-null and unique (`ip_key`, `event_id`, `event_id + line_number`), so left joins cannot multiply rows; rejects orphan money and checkout lines.
- Left-joins events with geolocation and event money (broadcast), and cart lines with cart money, so events with no IP match are **kept** and labeled (`missing_ip`, `missing_geo_mapping`, …).
- Converts Unix seconds to UTC `event_ts` / `event_date`; partitions Silver events by `event_date`.
- Parses only recognized price formats (`1.234,56`, `1,234.56`, `1 234,56`, `1'234.50`, …) into `DECIMAL(20,2)`; labels `ambiguous_separator` and `unsupported_format` instead of guessing.

### 3. Silver → Gold

- `fact_sales`: one row per **checkout_success event + cart line**, enriched with event context (date, store, device, IP-derived geography).
- `daily_events`: additive `event_count` by date, event type, store and country; reconciled back to the 41,432,473 total.
- Five natural-key dimensions and a JSON `quality_report` written last.

### 4. Serving

The seven Gold Parquet tables were loaded as native BigQuery tables in `glamira_gold` in v1. Six views (`vw_kpi`, `vw_daily_trend`, `vw_customer_behavior`, `vw_shopping_funnel`, `vw_top_products`, `vw_top_countries`) provide the reporting interface for Looker Studio.

---

## Data model

```mermaid
erDiagram
    DIM_DATE ||--o{ FACT_SALES : event_date
    DIM_STORE ||--o{ FACT_SALES : store_id
    DIM_COUNTRY ||--o{ FACT_SALES : country_code
    DIM_PRODUCT ||--o{ FACT_SALES : product_id
    DIM_DATE ||--o{ DAILY_EVENTS : event_date
    DIM_STORE ||--o{ DAILY_EVENTS : store_id
    DIM_COUNTRY ||--o{ DAILY_EVENTS : country_code
    DIM_EVENT_TYPE ||--o{ DAILY_EVENTS : event_type

    FACT_SALES {
        string event_id PK
        int line_number PK
        string order_key
        date event_date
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

| Table | Grain | Purpose |
|---|---|---|
| `fact_sales` | `event_id + line_number` | Checkout item line with quantity, order key, event context, listed price and currency status |
| `daily_events` | `event_date + event_type + store_id + country_code` | Additive event counts for behavior, funnel and traffic |
| `dim_date` | `event_date` | Year, month, day, day of week (Spark convention: 1 = Sunday) |
| `dim_store` / `dim_product` / `dim_country` / `dim_event_type` | natural key | Distinct observed keys (the source has no catalog master data) |

This is a logical fact constellation: keys are natural join keys, not enforced foreign keys, and some fact keys can be null. The two facts have different grains, so **aggregate each fact independently before combining** — never join them directly.

---

## Data quality

The Spark job enforces the following gates; any failure stops the run before `quality_report` is written. Missing order keys and invalid quantities are reported as quality diagnostics rather than hard gates.

| Check | v1 result |
|---|---|
| Bronze rows = expected, per input (5 inputs) | ✅ 41,432,473 · 3,239,627 · 822,438 · 187,901 · 35,065 |
| Lookup keys non-null and unique | ✅ |
| Orphan money rows / orphan checkout lines | ✅ 0 / 0 |
| Silver events = source events | ✅ 41,432,473 = 41,432,473 |
| Σ `daily_events.event_count` = Silver events | ✅ 41,432,473 |
| Event money joins / cart money joins | ✅ 187,901 / 35,065 |
| `fact_sales` rows = checkout cart lines, unique on grain | ✅ 35,065 |
| Missing order keys / null or non-positive quantities | ✅ 0 / 0 |

| Observed data condition | Count |
|---|---:|
| Geolocation: full / partial match | 40,945,783 / 20,969 |
| Geolocation: not found / IPv6 unsupported / non-public IP | 455,806 / 3,806 / 6,103 |
| Price parsing in `fact_sales`: parsed / ambiguous / missing | 35,058 / 5 / 2 |
| Currency in `fact_sales`: mapped / ambiguous / missing | 24,620 / 9,315 / 1,130 |

Aggregate manifests from the real run are in [`docs/evidence/`](docs/evidence/). They contain counts only — no raw records, IPs or keys.

---

## Business insights

**Browsing dominates.** Listing pages (11,259,694), product detail views (10,944,427) and option selection (8,844,342) make up **~74.94%** of all events, making product discovery and the configurator reasonable areas for further UX investigation; the counts do not establish causality.

**Aggregate event funnel**

| Stage | Events | Ratio vs previous stage |
|---|---:|---:|
| Product detail view | 10,944,427 | — |
| Add to cart | 187,901 | 1.72% |
| Checkout | 88,540 | 47.12% |
| Checkout success | 26,079 | 29.45% |

The largest drop is from product detail to add-to-cart. These ratios compare event volumes, not sequential customer journeys; a session-based funnel is listed under next steps.

**Top products and markets (by distinct order keys)**

| Product ID | Order keys | | IP-derived country | Order keys |
|---|---:|---|---|---:|
| 103896 | 872 | | Germany | 4,901 |
| 90736 | 651 | | United Kingdom | 2,760 |
| 94244 | 353 | | France | 1,800 |

Country comes from IP geolocation, not the shipping address. Daily order-key activity is generally higher from late April into May; the final day drops sharply and may be a partial day.

**Open question surfaced by the pipeline:** 26,079 checkout-success events vs. 26,031 distinct order keys (a gap of 48). This is flagged for investigation, not silently deduplicated.

---

## How to run

> ⚠️ The source dump, IP2Location database and HMAC key are private and **not** in this repository. Cloud steps create billable resources and are guarded by `CONFIRM_COST=yes`. Batch `v1` is complete; a rerun requires a new `RUN_ID`.

### Tests (no data, no cloud)

```bash
python3 -m venv .venv && source .venv/bin/activate
make install-dev   # use Python 3.12 and a compatible JDK (CI configured for Java 17)
make check         # ruff + bash syntax + pytest (unit tests and a local Spark end-to-end run)
```

The tests use a few hand-written rows to exercise parsing, join safety, reconciliation gates and the no-overwrite guard. Mock CLI tests check deployment safeguards without contacting Google Cloud or GitHub. They are not samples of the GLAMIRA data.

### Local preparation

```bash
pip install -r requirements-local.txt
SOURCE=/private/path/glamira_dump.tar.gz        # or an extracted summary.bson
GEO_DB=/private/path/IP-COUNTRY-REGION-CITY.BIN
LOCAL=/private/path/glamira-work && mkdir -p "$LOCAL"
(cd src/local_prep

python glamira_profile.py     --source "$SOURCE" --bin "$GEO_DB" --limit 10000 --output "$LOCAL/sample"   # dry sample
python glamira_profile.py     --source "$SOURCE" --bin "$GEO_DB" --output "$LOCAL/glamira_full"
python glamira_to_parquet.py  --source "$SOURCE" --geo-csv "$LOCAL/glamira_full/ip_geolocation.csv" \
                              --output "$LOCAL/glamira_parquet_full" --key "$LOCAL/.glamira_hmac.key"
python glamira_audit_nested.py --events "$LOCAL/glamira_parquet_full/events" \
                              --null-stats "$LOCAL/glamira_full/null_by_event.csv" --output "$LOCAL/glamira_nested_audit.json"
python glamira_cloud_ready.py --source "$LOCAL/glamira_parquet_full" --output "$LOCAL/glamira_cloud_ready" \
                              --key "$LOCAL/.glamira_hmac.key"
python glamira_money_patch.py --source "$LOCAL/glamira_parquet_full" --cloud "$LOCAL/glamira_cloud_ready" \
                              --output "$LOCAL/glamira_money_patch"
)
```

The bulk preparation scripts protect output directories; check completion manifests and incomplete-run markers before uploading. Review the nested audit and all output schemas, and obtain permission to process and share the source data.

### Cloud deployment

Prerequisites: a private bucket and target BigQuery/Dataproc region that match; a dedicated service account with least-privilege access; Private Google Access on the subnet.

```bash
cp config/pipeline.env.example config/pipeline.env   # fill in your own resources (git-ignored)

# Initial upload to a NEW bucket only; skip if Bronze is already validated.
CONFIRM_COST=yes scripts/gcp/01_upload_bronze.sh
scripts/gcp/02_check_bronze.sh                        # read-only: expect 83 / 7 / 83 / 1 / 1 files
CONFIRM_COST=yes scripts/gcp/03_submit_dataproc.sh    # new RUN_ID only; never overwrites a run
CONFIRM_COST=yes scripts/gcp/04_load_bigquery.sh      # validate completion report, create fresh run-specific dataset
scripts/gcp/05_dry_run_sql.sh                         # BigQuery dry run of the analytics SQL (no data scanned)
```

For a new run use a matching run-specific dataset (e.g. `glamira_gold_v2`). An incomplete load is not resumed automatically; investigate before retrying with a new version. After reconciling all seven native tables, replace both `YOUR_PROJECT` and `glamira_gold` in the view template with the intended project and dataset. Create the views and connect Looker Studio. For the existing v1 project, no rerun or new upload is needed. A successful Spark run prints `GLAMIRA_ETL_COMPLETE {…quality report…}`.

---

## Limitations and next steps

- **Revenue is intentionally not reported.** Price is a listed price, unit-vs-line semantics are unverified, 9,315 checkout lines have ambiguous currency symbols and no FX rates are applied.
- **Funnel is event-based.** Next: sessionize events and build an ordered, user-level conversion funnel.
- **Order semantics.** Investigate the 48-event gap between checkout-success events and distinct order keys with explicit deduplication rules.
- **Operations.** Orchestration (Cloud Composer / Workflows), incremental loads, monitoring, alerting and cost controls. The expected Bronze counts are pinned to the v1 snapshot as a reconciliation gate; a production version would read them from a run manifest.
- **Enrichment.** Product catalog and transaction sources to replace natural-key-only dimensions.

---

## Security and data handling

The curated repository contains no known credentials, actual project IDs, bucket names, dashboard sharing URLs or raw records. Automated checks do not guarantee absence of sensitive information. Real configuration lives in git-ignored `config/pipeline.env`. All cloud resources for v1 are private with public access prevention and uniform bucket-level access. The source data belongs to its provider and is used for educational purposes only. Confirm course and data-provider permissions before public release. Keep data, credentials, real configuration and sensitive dashboard screenshots out of Git.

## Publishing

Review the tracked files, history, data-provider permissions and the [review notes](docs/review_notes.md). If authorized, authenticate locally with GitHub CLI and run `CONFIRM_PUBLISH=yes bash publish_to_github.sh` to create a new **private** repository. The helper refuses to push to an existing remote or a non-private repository. Review any screenshots separately before adding them.

## Acknowledgements

Built as Project 5 of the UniGap Data Engineering program (K28). AI assistants (ChatGPT, Claude) helped with code, SQL and documentation; all processing results were produced and verified in the author's own local and Google Cloud environments.
