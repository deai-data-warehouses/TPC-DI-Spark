#!/bin/bash
set -euo pipefail

# Absolute path of the folder holding this script (the repo root).
ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"

export AIRFLOW_HOME="$ROOT/airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$ROOT/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False

# Most task instances running at once. The LocalExecutor starts one worker process per
# slot (the default, 32, leaves ~30 idle workers using RAM). Must stay >= the widest
# point of the parallel DAG (up to 9 tasks at once), or Airflow itself caps its parallelism.
export AIRFLOW__CORE__PARALLELISM=10

# Local only: no login, everyone is admin.
export AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS=True

cd "$ROOT"
exec uv run airflow standalone