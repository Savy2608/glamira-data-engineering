#!/usr/bin/env bash
# Create a NEW run-specific dataset. Never skip, append, or overwrite existing tables.
source "$(dirname "$0")/_common.sh"
require_cost_confirmation
require_new_run
: "${DATASET:?Set a fresh dataset such as glamira_gold_v2}"
if [[ "$DATASET" != "glamira_gold_$RUN_ID" ]]; then
  echo "Use the run-specific dataset glamira_gold_$RUN_ID (do not touch v1)." >&2; exit 1
fi

# Read and validate the completed Spark report, not just the object's presence.
gcloud storage cat "$BUCKET/gold/$RUN_ID/quality_report/part-*" |
  python3 -c 'import json, sys
r = json.load(sys.stdin)
if (r.get("complete") is not True or r.get("run_id") != sys.argv[1]
    or r.get("silver_events") != 41432473 or r.get("daily_event_total") != 41432473
    or r.get("gold_sales_lines") != 35065):
    raise SystemExit("Quality report mismatch: refusing to load Gold")
' "$RUN_ID"

# bq mk without --force fails if the destination already exists. A partial load
# is deliberately not resumable by this script: inspect it manually before retry.
if bq --location="$REGION" show "$PROJECT:$DATASET" >/dev/null 2>&1; then
  echo "Destination dataset already exists. Refusing to load." >&2; exit 1
fi
bq --location="$REGION" mk --dataset "$PROJECT:$DATASET"
for TABLE in fact_sales daily_events dim_date dim_product dim_store dim_country dim_event_type; do
  bq --location="$REGION" load --source_format=PARQUET \
    "$PROJECT:$DATASET.$TABLE" "$BUCKET/gold/$RUN_ID/$TABLE/*.parquet"
done
echo "Seven loads completed; validate counts before connecting reporting views."
