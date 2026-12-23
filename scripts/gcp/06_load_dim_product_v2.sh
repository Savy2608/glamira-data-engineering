#!/usr/bin/env bash
# Load the enriched product dimension into a NEW dataset. The v1 dataset is only read by the views.
source "$(dirname "$0")/_common.sh"
require_cost_confirmation
: "${DIM_DIR:?Set DIM_DIR to the build_dim_product.py output directory}"
PRODUCT_DATASET="${PRODUCT_DATASET:-glamira_products_v2}"
if ! [[ "$PRODUCT_DATASET" =~ ^glamira_products_v[2-9][0-9]*$ ]]; then
  echo "PRODUCT_DATASET must look like glamira_products_v2 or glamira_products_v3." >&2; exit 1
fi
python3 - "$DIM_DIR/dim_product_summary.json" <<'PY'
import json, sys
r = json.load(open(sys.argv[1]))
if r.get("complete") is not True or r["dim_product_rows"] != 19557 or r["sales_lines_after_join"] != 35065:
    raise SystemExit("Dimension summary mismatch: refusing to load")
PY
if bq --location="$REGION" show "$PROJECT:$PRODUCT_DATASET" >/dev/null 2>&1; then
  echo "Destination dataset already exists. Refusing to load." >&2; exit 1
fi
bq --location="$REGION" mk --dataset "$PROJECT:$PRODUCT_DATASET"
bq --location="$REGION" load --source_format=PARQUET "$PROJECT:$PRODUCT_DATASET.dim_product" "$DIM_DIR/dim_product.parquet"
echo "Loaded. sql/03_product_enrichment.sql has the checks and the v2 views; adjust its dataset name for another version."
