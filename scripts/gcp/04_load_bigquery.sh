#!/usr/bin/env bash
# Load Gold Parquet into native BigQuery tables. Skips tables that already exist (never appends).
source "$(dirname "$0")/_common.sh"
require_cost_confirmation
: "${RUN_ID:?}" "${DATASET:=glamira_gold}"
gcloud storage cat "$BUCKET/gold/$RUN_ID/quality_report/part-*" >/dev/null \
  || { echo "quality_report missing: the Spark run did not complete." >&2; exit 1; }
bq show "$PROJECT:$DATASET" >/dev/null 2>&1 || bq --location="$REGION" mk --dataset "$PROJECT:$DATASET"
for TABLE in fact_sales daily_events dim_date dim_product dim_store dim_country dim_event_type; do
  if bq show "$PROJECT:$DATASET.$TABLE" >/dev/null 2>&1; then
    echo "Table exists; skipping $TABLE"
  else
    bq --location="$REGION" load --source_format=PARQUET \
      "$PROJECT:$DATASET.$TABLE" "$BUCKET/gold/$RUN_ID/$TABLE/*.parquet"
  fi
done
