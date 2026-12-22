#!/usr/bin/env bash
# Validate the supplied read-only SQL. No live query execution.
source "$(dirname "$0")/_common.sh"
: "${DATASET:=glamira_gold}"
if ! [[ "$DATASET" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]]; then
  echo "Invalid dataset identifier." >&2; exit 1
fi
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
# The supplied templates contain no semicolons in SQL literals. Strip comments
# before splitting so punctuation in comments cannot corrupt a query.
python3 - "$ROOT/sql/01_validation_and_analytics.sql" "$tmp" "$PROJECT" "$DATASET" <<'PY'
from pathlib import Path
import sys
source, output, project, dataset = sys.argv[1:]
sql = Path(source).read_text()
sql = "\n".join(line for line in sql.splitlines() if not line.lstrip().startswith("--"))
sql = sql.replace("YOUR_PROJECT.glamira_gold.", f"{project}.{dataset}.")
queries = [part.strip() for part in sql.split(";") if part.strip()]
if len(queries) != 9:
    raise SystemExit(f"Expected 9 validation statements, found {len(queries)}")
for i, query in enumerate(queries, 1):
    if query.split()[0].upper() not in ("SELECT", "WITH"):
        raise SystemExit("Only SELECT / WITH allowed")
    (Path(output) / f"q{i:02}.sql").write_text(query + ";\n")
PY
for f in "$tmp"/q*.sql; do
  echo "== $(basename "$f")"
  bq --project_id="$PROJECT" --location="$REGION" query --use_legacy_sql=false --dry_run < "$f"
done
