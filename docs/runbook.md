# Runbook

Batch `v1` is complete and does not need to be rerun. These steps document how to reproduce the pipeline for an authorized user who has the private inputs. Expected row and file counts are pinned to the v1 snapshot.

## Private inputs (never commit)

- Source archive containing `dump/countly/summary.bson`
- IP2Location `.BIN` database
- 32-byte HMAC key. `glamira_to_parquet.py` creates it on first use. Keep the same key for later steps so pseudonyms stay consistent.

## 1. Local preparation

```bash
pip install -r requirements-local.txt
SOURCE=/private/path/glamira_dump.tar.gz        # or an extracted summary.bson
GEO_DB=/private/path/IP-COUNTRY-REGION-CITY.BIN
LOCAL=/private/path/glamira-work
mkdir -p "$LOCAL"
cd src/local_prep

# Optional 10,000-document trial
python glamira_profile.py --source "$SOURCE" --bin "$GEO_DB" --limit 10000 --output "$LOCAL/sample"

# Full run
python glamira_profile.py --source "$SOURCE" --bin "$GEO_DB" --output "$LOCAL/glamira_full"
python glamira_to_parquet.py --source "$SOURCE" --geo-csv "$LOCAL/glamira_full/ip_geolocation.csv" \
  --output "$LOCAL/glamira_parquet_full" --key "$LOCAL/.glamira_hmac.key"
python glamira_audit_nested.py --events "$LOCAL/glamira_parquet_full/events" \
  --null-stats "$LOCAL/glamira_full/null_by_event.csv" --output "$LOCAL/glamira_nested_audit.json"
python glamira_cloud_ready.py --source "$LOCAL/glamira_parquet_full" --output "$LOCAL/glamira_cloud_ready" \
  --key "$LOCAL/.glamira_hmac.key"
python glamira_money_patch.py --source "$LOCAL/glamira_parquet_full" --cloud "$LOCAL/glamira_cloud_ready" \
  --output "$LOCAL/glamira_money_patch"
cd ../..
```

| Script | Purpose |
|---|---|
| `glamira_profile.py` | Counts events and field nulls/types, classifies IPs, geolocates them offline |
| `glamira_to_parquet.py` | Writes typed Parquet, applies HMAC keys to user, device and IP, reconciles with the profile. **Local only:** order IDs, user agents and nested payloads are still raw here |
| `glamira_audit_nested.py` | Reports structure and sensitive-pattern counts in nested JSON, without values |
| `glamira_cloud_ready.py` | Drops or pseudonymizes the remaining sensitive fields and flattens cart lines |
| `glamira_money_patch.py` | Writes price and currency text for 187,901 add-to-cart events and 35,065 checkout lines, without interpreting decimal separators |

Before uploading:

- Review the nested audit and the output schemas.
- Check that no output directory contains `RUN_INCOMPLETE.txt`.
- Upload only `glamira_cloud_ready` and `glamira_money_patch`.

## 2. Google Cloud

Prerequisites: permission to process the data; a private bucket in the same region as Dataproc and BigQuery; a dedicated least-privilege service account; Private Google Access on the subnet.

```bash
cp config/pipeline.env.example config/pipeline.env   # git-ignored; fill in your own resources

CONFIRM_COST=yes scripts/gcp/01_upload_bronze.sh     # new bucket only; skip if Bronze is already validated
scripts/gcp/02_check_bronze.sh                       # read-only; expects 83 / 7 / 83 / 1 / 1 files
CONFIRM_COST=yes scripts/gcp/03_submit_dataproc.sh   # requires a new RUN_ID such as v2
CONFIRM_COST=yes scripts/gcp/04_load_bigquery.sh     # requires a new dataset such as glamira_gold_v2
scripts/gcp/05_dry_run_sql.sh                        # BigQuery dry run; no query is executed
```

A successful Spark run prints `GLAMIRA_ETL_COMPLETE` followed by the quality report.

To create the reporting views, replace `YOUR_PROJECT` and `glamira_gold` in [`sql/02_dashboard_views.sql`](../sql/02_dashboard_views.sql) with the new project and dataset, then run each statement separately.

## 3. When something fails

| Symptom | Action |
|---|---|
| `Run prefix already exists` | Use a new `RUN_ID`; runs are never overwritten |
| `row count mismatch` | Bronze differs from the v1 snapshot; compare it with the manifests before changing any expected count |
| `duplicate join key`, `null join key` or `unexpected rows` | Fix the upstream input; do not bypass the gate |
| BigQuery load stops partway | Inspect the new dataset by hand; the script does not resume a partial load |
| `event patch joins` or `cart patch joins` mismatch | Check that `glamira_cloud_ready` and `glamira_money_patch` were built from the same Parquet staging |

## 4. Product enrichment (v2)

Runs locally and does not change v1. Outputs contain no personal data, but keep them out of Git: the catalog belongs to GLAMIRA.

```bash
CATALOG=/private/path/glamira_product_catalog
python src/product_catalog/extract_candidates.py --source "$SOURCE" --output "$CATALOG/extract"

# Public web archive. Sends no request to GLAMIRA. Review a small run before using --all.
python src/product_catalog/collect_archive.py index --candidates "$CATALOG/extract/url_candidates.csv" \
  --dimension "$CATALOG/dim_product_v2/dim_product.parquet" --output "$CATALOG/archive"
python src/product_catalog/collect_archive.py collect --candidates "$CATALOG/extract/url_candidates.csv" \
  --dimension "$CATALOG/dim_product_v2/dim_product.parquet" --output "$CATALOG/archive"

# Only with permission from the site. Trial first (20 products); review it before using --all.
python src/product_catalog/crawl_products.py --candidates "$CATALOG/extract/url_candidates.csv" --output "$CATALOG/crawl"

# Run once without --archive to create the dimension used above, then again with --archive "$CATALOG/archive"
# and a new --output. Add --crawl "$CATALOG/crawl" when crawl results exist.
python src/product_catalog/build_dim_product.py --cloud-ready "$LOCAL/glamira_cloud_ready" \
  --extract "$CATALOG/extract" --output "$CATALOG/dim_product_v2"
```

- Rerun the crawler with the same `--output` to resume. Finished products are skipped and errors are retried.
- Exit code 3 means the site denied access or sent a challenge. Stop and ask for permission; do not change the user agent or domain to get around it.
- The archive collector resumes the same way: about 15 minutes to index 11 crawls and 40 to collect. Exit code 3 means the archive kept refusing or failing; wait and rerun later. Expected: 8,435 products.
- Expected from the extraction: 41,432,473 documents and 19,417 product IDs.

To publish v2 (billable), run `CONFIRM_COST=yes DIM_DIR="$CATALOG/dim_product_v2" scripts/gcp/06_load_dim_product_v2.sh`. It creates a new dataset, `glamira_products_v2`. Then run [`sql/03_product_enrichment.sql`](../sql/03_product_enrichment.sql) one statement at a time. This was done on 2026-12-22: 19,557 unique keys, 35,065 sales lines before and after the join, and no change to the v1 tables.

The build with archive columns was loaded the same way on 2026-12-23, with `PRODUCT_DATASET=glamira_products_v3`. The script creates a new dataset each time, so v1 and v2 did not change. The dashboard views come from [`sql/04_dashboard_views_v3.sql`](../sql/04_dashboard_views_v3.sql); run its statements in order, because later views read earlier ones.

## 5. MongoDB VM

The VM has its own network. The only inbound rule is SSH from Google's Identity-Aware Proxy range, and MongoDB listens on localhost with authentication on.

**Completed run (2026-12-22):** the import took 23 minutes, and the count check and index builds another 10. IP geolocation took 8 minutes and the quality checks 5. All seven comparisons with v1 passed; see [`mongodb_summary.json`](evidence/mongodb_summary.json) and [`mongodb_explore.txt`](evidence/mongodb_explore.txt). Connections from the internet to ports 22 and 27017 were blocked when tested.

**Estimated cost** (us-central1 list prices read on 2026-12-22; check before running):

| Item | Price | One 8-hour session | Left for a month |
|---|---|---:|---:|
| `e2-standard-2` VM | $0.067 per hour | $0.54 | $48.92 if running; $0 if stopped |
| External IPv4 | $0.005 per hour | $0.04 | $3.65 if running; $0 if stopped |
| 100 GB balanced disk | about $0.10 per GB-month | $0.11 | $10.00, **even when stopped** |
| Raw archive, 5.5 GB Standard storage | about $0.02 per GB-month | <$0.01 | $0.11 |
| **Total** | | **about $0.70** | about $10.11 with the VM stopped |

**Privacy:** the raw archive contains IP and e-mail addresses. Uploading it changes the v1 rule that raw identifiers stay on the local machine, so it needs a separate `CONFIRM_RAW_PII=yes`.

On your computer:

```bash
cp config/vm.env.example config/vm.env    # git-ignored; fill in your own resources
CONFIRM_COST=yes CONFIRM_RAW_PII=yes scripts/vm/01_upload_raw.sh
CONFIRM_COST=yes scripts/vm/02_create_vm.sh
gcloud compute ssh glamira-mongo --project=YOUR_PROJECT --zone=us-central1-a --tunnel-through-iap
```

On the VM:

```bash
sudo apt-get update && sudo apt-get install -y git
git clone https://github.com/Savy2608/glamira-data-engineering.git && cd glamira-data-engineering
scripts/vm/03_install_mongodb.sh
RAW_BUCKET=raw_your-unique-suffix scripts/vm/04_import_bson.sh
source ~/.glamira_mongo.env
mongosh "$MONGO_URI" --quiet --file src/mongodb/explore.js | tee ~/explore_output.txt
python3 -m venv ~/venv && ~/venv/bin/pip install -r requirements-local.txt
~/venv/bin/python src/mongodb/process_ip_locations.py --bin ~/IP-COUNTRY-REGION-CITY.BIN --output ~/ip_locations.csv
mongosh "$MONGO_URI" --quiet --file src/mongodb/quality_checks.js
```

Copy the IP2Location file to the VM first with `gcloud compute scp --tunnel-through-iap`. Expect 41,432,473 documents and 3,239,627 unique valid IPs.

When finished, save the command output as evidence and run `scripts/vm/05_stop_vm.sh`. The VM also stops itself after `MAX_RUN` (12 hours by default). Delete the VM to end disk charges.

## 6. Publishing safeguards

`scripts/check_publish.py` checks every committed file version against an allowlist and a few high-confidence secret patterns. It supplements, but does not replace, manual review. `publish_to_github.sh` was written to create a new private repository and refuses to run when a remote already exists.
