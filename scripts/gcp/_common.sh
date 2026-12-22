#!/usr/bin/env bash
# Shared helpers for the GCP scripts. Sourced, not executed.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
ENV_FILE="${ENV_FILE:-$ROOT/config/pipeline.env}"
if [[ ! -f "$ENV_FILE" ]]; then
  echo "Missing $ENV_FILE. Copy config/pipeline.env.example and fill it in." >&2
  exit 1
fi
# shellcheck disable=SC1090
source "$ENV_FILE"
: "${PROJECT:?}" "${REGION:?}" "${BUCKET:?}"
if [[ "$PROJECT" == your-* || "$BUCKET" == *your-private-bucket* ]]; then
  echo "config/pipeline.env still contains placeholders." >&2
  exit 1
fi

# Any step that can create billable resources requires an explicit opt-in.
require_cost_confirmation() {
  if [[ "${CONFIRM_COST:-}" != "yes" ]]; then
    echo "This step can incur Google Cloud charges. Re-run with CONFIRM_COST=yes to proceed." >&2
    exit 2
  fi
}

# Snapshot reproduction only; preserve the completed v1 deployment.
require_new_run() {
  if ! [[ "${RUN_ID:-}" =~ ^v[0-9]+$ ]] || [[ "$RUN_ID" == v1 ]]; then
    echo "Choose a new numeric version (v2, v3, ...); v1 is already complete." >&2; exit 1
  fi
}
