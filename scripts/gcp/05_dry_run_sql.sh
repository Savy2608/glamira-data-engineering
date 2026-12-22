#!/usr/bin/env bash
# Validate SQL with BigQuery dry runs (no data scanned, no charge) and print bytes that would be processed.
source "$(dirname "$0")/_common.sh"
: "${DATASET:=glamira_gold}"
sed "s/YOUR_PROJECT/$PROJECT/g" "$ROOT/sql/01_validation_and_analytics.sql" \
  | awk 'BEGIN{RS=";"} NF{print > sprintf("/tmp/glamira_q%02d.sql", ++n)}'
for f in /tmp/glamira_q*.sql; do
  grep -qiE '^\s*(select|with)' <(grep -v '^\s*--' "$f") || continue
  echo "== $(basename "$f")"
  bq query --use_legacy_sql=false --dry_run --location="$REGION" < "$f"
done
rm -f /tmp/glamira_q*.sql
