#!/usr/bin/env bash
# Read-only: compare Bronze file counts with the v1 layout (83 / 7 / 83 / 1 / 1).
source "$(dirname "$0")/_common.sh"
declare -A EXPECTED=([events]=83 [ip_geo]=7 [cart_items]=83 [event_money]=1 [cart_money]=1)
status=0
for table in events ip_geo cart_items event_money cart_money; do
  n=$(gcloud storage ls "$BUCKET/bronze/$table/*.parquet" | wc -l)
  printf '%-12s files=%-4s expected=%s\n' "$table" "$n" "${EXPECTED[$table]}"
  [[ "$n" -eq "${EXPECTED[$table]}" ]] || status=1
done
exit $status
