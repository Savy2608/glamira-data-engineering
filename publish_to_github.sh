#!/usr/bin/env bash
# One-time helper. Does not run unless explicitly requested by the local user.
set -euo pipefail
OWNER="${OWNER:-Savy2608}"
REPO="${REPO:-glamira-data-engineering}"
cd "$(dirname "$0")"
if [[ "${CONFIRM_PUBLISH:-}" != yes ]]; then
  echo "Review the repository first. Set CONFIRM_PUBLISH=yes to create a PRIVATE repo and push main." >&2
  exit 2
fi
if [[ "$(git branch --show-current)" != main || -n "$(git status --porcelain --untracked-files=normal)" ]]; then
  echo "Require a clean main branch; review and commit changes before publishing." >&2; exit 1
fi
if [[ -n "$(git remote)" ]]; then
  echo "A remote already exists. Inspect it manually; this helper is only for a new repo." >&2; exit 1
fi
# Audit history before making any GitHub request.
python3 scripts/check_publish.py
gh auth status >/dev/null
if [[ "$(gh api user --jq .login | tr '[:upper:]' '[:lower:]')" != "$(printf '%s' "$OWNER" | tr '[:upper:]' '[:lower:]')" ]]; then
  echo "Logged-in GitHub account does not match OWNER." >&2; exit 1
fi
gh repo create "$OWNER/$REPO" --private \
  --description "Batch data pipeline for 41.4M e-commerce events: BSON to BigQuery with PySpark, Dataproc Serverless and data-quality gates" \
  --source . --remote origin
if [[ "$(gh repo view "$OWNER/$REPO" --json visibility --jq .visibility)" != PRIVATE ]]; then
  echo "Repository visibility is not PRIVATE. Refusing to push." >&2; exit 1
fi
git push -u origin main
gh repo edit "$OWNER/$REPO" --add-topic data-engineering,data-pipeline,etl,python,pyspark,google-cloud,bigquery,dataproc,medallion-architecture,data-quality,data-modeling,sql
echo "Done: https://github.com/$OWNER/$REPO (private)"
