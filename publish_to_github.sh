#!/usr/bin/env bash
# One-time helper: create the PRIVATE GitHub repo and push. Requires GitHub CLI (`gh auth login` first).
set -euo pipefail
OWNER="${OWNER:-Savy2608}"
REPO="${REPO:-glamira-data-engineering}"
cd "$(dirname "$0")"
gh auth status >/dev/null
# Last-chance safety check: refuse to push anything that looks like data or secrets.
if git ls-files | grep -Ei '\.(bson|parquet|bin|key|pem|sqlite|tar\.gz)$|pipeline\.env$|credentials.*\.json$'; then
  echo "Refusing to push: tracked files above look sensitive." >&2; exit 1
fi
gh repo create "$OWNER/$REPO" --private \
  --description "End-to-end GCP batch pipeline: 41.4M e-commerce events, BSON -> GCS Bronze/Silver/Gold -> Dataproc PySpark -> BigQuery -> Looker Studio" \
  --source . --remote origin --push
gh repo edit "$OWNER/$REPO" --add-topic data-engineering,gcp,pyspark,bigquery,dataproc,etl,medallion-architecture,looker-studio
echo "Done: https://github.com/$OWNER/$REPO (private)"
