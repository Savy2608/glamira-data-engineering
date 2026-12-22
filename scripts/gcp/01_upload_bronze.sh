#!/usr/bin/env bash
# Upload ONLY the reviewed cloud-ready + money-patch Parquet files to GCS Bronze.
source "$(dirname "$0")/_common.sh"
require_cost_confirmation
: "${LOCAL:?}"
for f in "$LOCAL/glamira_cloud_ready/RUN_INCOMPLETE.txt" "$LOCAL/glamira_money_patch/RUN_INCOMPLETE.txt"; do
  if [[ -e "$f" ]]; then echo "Incomplete local run detected: $f" >&2; exit 1; fi
done
require_new_run
# This is an initial upload into a fresh Bronze prefix; do not reuse v1 Bronze.
for table in events ip_geo cart_items; do
  gcloud storage cp --if-generation-match=0 "$LOCAL/glamira_cloud_ready/$table/"*.parquet "$BUCKET/bronze/$table/"
done
for table in event_money cart_money; do
  gcloud storage cp --if-generation-match=0 "$LOCAL/glamira_money_patch/$table/"*.parquet "$BUCKET/bronze/$table/"
done
"$(dirname "$0")/02_check_bronze.sh"
