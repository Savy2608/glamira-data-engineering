#!/usr/bin/env bash
# Run ON THE VM. Streams the archive from GCS into MongoDB without writing the 33.5 GB BSON to disk.
set -euo pipefail
: "${RAW_BUCKET:?Set RAW_BUCKET}"
EXPECTED="${EXPECTED:-41432473}"
# shellcheck disable=SC1091
source "$HOME/.glamira_mongo.env"
if [[ "$(mongosh "$MONGO_URI" --quiet --eval 'db.summary.estimatedDocumentCount()')" != 0 ]]; then
  echo "countly.summary is not empty; inspect it before importing again." >&2; exit 1
fi
CONF="$(mktemp)"; trap 'rm -f -- "$CONF"' EXIT   # keeps the password out of the process list
printf 'uri: "%s"\n' "$MONGO_URI" > "$CONF"
gcloud storage cat "gs://$RAW_BUCKET/raw/glamira_dump.tar.gz" |
  tar -xzOf - --wildcards '*dump/countly/summary.bson' |
  mongorestore --config="$CONF" --db=countly --collection=summary --numInsertionWorkersPerCollection=4 -
n="$(mongosh "$MONGO_URI" --quiet --eval 'db.summary.countDocuments({})')"
echo "documents=$n expected=$EXPECTED"
[[ "$n" == "$EXPECTED" ]] || { echo "Document count mismatch." >&2; exit 1; }
mongosh "$MONGO_URI" --quiet --eval 'db.summary.createIndex({collection: 1}); db.summary.createIndex({ip: 1})'
