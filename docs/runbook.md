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

## 4. Publishing safeguards

`scripts/check_publish.py` checks every committed file version against an allowlist and a few high-confidence secret patterns. It supplements, but does not replace, manual review. `publish_to_github.sh` was written to create a new private repository and refuses to run when a remote already exists.
