#!/usr/bin/env bash
# Submit the Bronze -> Silver -> Gold PySpark job to Dataproc Serverless.
# Billable. The job refuses to overwrite an existing silver/<run_id> or gold/<run_id> prefix.
source "$(dirname "$0")/_common.sh"
require_cost_confirmation
: "${SA:?}" "${RUN_ID:?}"
if [[ "$RUN_ID" == "v1" ]]; then
  echo "v1 already completed. Choose a new RUN_ID." >&2; exit 1
fi
gcloud storage cp "$ROOT/src/spark/glamira_spark_etl.py" "$BUCKET/scripts/glamira_spark_etl.py"
gcloud dataproc batches submit pyspark "$BUCKET/scripts/glamira_spark_etl.py" \
  --project="$PROJECT" --region="$REGION" --batch="glamira-etl-$RUN_ID" \
  --service-account="$SA" --subnet="${SUBNET:-default}" \
  -- --base "$BUCKET" --run-id "$RUN_ID"
