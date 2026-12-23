#!/bin/bash
# Queues tpcdi_benchmark runs: 3 rounds over scale factors 3, 5, 7, 10 and 15.
# Needs Airflow already running (./airflow.sh) and the data in data/sf<N>/.
# The DAG has max_active_runs=1, so the runs queue up and execute one at a time,
# in trigger order. Run ids are bench_sf<N>_r<round>.
set -euo pipefail

# Repo root, so the script works from any directory.
REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

# Same Airflow home and DAG folder as airflow.sh.
export AIRFLOW_HOME="$REPO_DIR/airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$REPO_DIR/dags"

cd "$REPO_DIR"

for round in 1 2 3; do
  for sf in 3 5 7 10 15; do
    uv run airflow dags trigger tpcdi_benchmark \
      -c "{\"scale_factor\": $sf}" \
      -r "bench_sf${sf}_r${round}"
    sleep 1   # keeps the trigger order unambiguous
  done
done
