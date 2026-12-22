#!/usr/bin/env bash
# Submit the Bronze -> Silver -> Gold PySpark job to Dataproc Serverless.
# Billable. The job refuses to overwrite an existing silver/<run_id> or gold/<run_id> prefix.
source "$(dirname "$0")/_common.sh"
require_cost_confirmation
: "${SA:?}" "${RUN_ID:?}"
require_new_run
script_uri="$BUCKET/scripts/$RUN_ID/glamira_spark_etl.py"
gcloud storage cp --if-generation-match=0 "$ROOT/src/spark/glamira_spark_etl.py" "$script_uri"
gcloud dataproc batches submit pyspark "$script_uri" \
  --project="$PROJECT" --region="$REGION" --batch="glamira-etl-$RUN_ID" \
  --service-account="$SA" --subnet="${SUBNET:-default}" \
  -- --base "$BUCKET" --run-id "$RUN_ID"
