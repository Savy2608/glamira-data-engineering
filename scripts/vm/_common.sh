#!/usr/bin/env bash
# Shared helpers for the optional MongoDB VM. Sourced, not executed.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
VM_ENV_FILE="${VM_ENV_FILE:-$ROOT/config/vm.env}"
if [[ ! -f "$VM_ENV_FILE" ]]; then
  echo "Missing $VM_ENV_FILE. Copy config/vm.env.example and fill it in." >&2; exit 1
fi
# shellcheck disable=SC1090
source "$VM_ENV_FILE"
: "${PROJECT:?}" "${REGION:?}" "${ZONE:?}" "${VM:?}" "${RAW_BUCKET:?}"
if [[ "$PROJECT" == your-* || "$RAW_BUCKET" == *your-unique-suffix* ]]; then
  echo "config/vm.env still contains placeholders." >&2; exit 1
fi
NETWORK="$VM-net"
VM_SA="$VM-sa@$PROJECT.iam.gserviceaccount.com"
export NETWORK VM_SA

require_yes() { # name, message
  if [[ "${!1:-}" != yes ]]; then echo "$2 Re-run with $1=yes to proceed." >&2; exit 2; fi
}
