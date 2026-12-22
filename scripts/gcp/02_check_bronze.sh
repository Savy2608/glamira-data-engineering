#!/usr/bin/env bash
# Read-only: compare Bronze file counts with v1 layout; compatible with Bash 3.2.
source "$(dirname "$0")/_common.sh"
status=0
for entry in events:83 ip_geo:7 cart_items:83 event_money:1 cart_money:1; do
  table="${entry%:*}"
  expected="${entry#*:}"
  n=$(gcloud storage ls "$BUCKET/bronze/$table/*.parquet" | wc -l)
  printf '%-12s files=%-4s expected=%s\n' "$table" "$n" "$expected"
  [[ "$n" -eq "$expected" ]] || status=1
done
exit "$status"
