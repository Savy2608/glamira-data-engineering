#!/usr/bin/env bash
# Create a private raw bucket and upload the original archive (about 5.5 GB). Billable.
source "$(dirname "$0")/_common.sh"
require_yes CONFIRM_COST "This creates billable storage."
require_yes CONFIRM_RAW_PII "The raw archive contains IP and e-mail addresses that v1 deliberately kept local."
: "${SOURCE_ARCHIVE:?}"
if [[ ! -f "$SOURCE_ARCHIVE" ]]; then echo "Archive not found." >&2; exit 1; fi
if gcloud storage buckets describe "gs://$RAW_BUCKET" --project="$PROJECT" >/dev/null 2>&1; then
  echo "Bucket already exists; inspect it before reusing." >&2; exit 1
fi
gcloud storage buckets create "gs://$RAW_BUCKET" --project="$PROJECT" --location="$REGION" \
  --default-storage-class=STANDARD --uniform-bucket-level-access --public-access-prevention
gcloud storage cp --if-generation-match=0 "$SOURCE_ARCHIVE" "gs://$RAW_BUCKET/raw/glamira_dump.tar.gz"
gcloud storage ls -l "gs://$RAW_BUCKET/raw/"
