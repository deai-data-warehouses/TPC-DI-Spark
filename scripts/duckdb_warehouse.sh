#!/bin/bash
# Browse spark-warehouse/ with the DuckDB UI (http://localhost:4213).
# Every Delta table becomes a view with the same name, read with delta_scan, so
# queries always see the current data. The database is in memory: nothing is written.
# Usage: scripts/duckdb_warehouse.sh            (opens the UI)
#        scripts/duckdb_warehouse.sh -c "SQL"   (runs one query, no UI)
set -euo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
WAREHOUSE="$REPO_DIR/spark-warehouse"

SQL="INSTALL delta; LOAD delta;"
for table in "$WAREHOUSE"/*/; do
    name="$(basename "$table")"
    SQL+=" CREATE VIEW $name AS SELECT * FROM delta_scan('$WAREHOUSE/$name');"
done

if [ $# -gt 0 ]; then
    exec duckdb -cmd "$SQL" "$@"
else
    exec duckdb -cmd "$SQL" -ui
fi
