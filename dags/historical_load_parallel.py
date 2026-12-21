import sys
from pathlib import Path

from airflow.sdk import dag

# The src.* and config.* packages are imported from the repo root.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.orchestration import audit_tasks as a
from src.orchestration import historical_load_tasks as t
from src.orchestration.run_metadata_tasks import record_run_metadata
from src.orchestration.spark_server_tasks import spark_server_down, spark_server_up
from src.orchestration.spark_task import DAG_PARAMS


@dag(
    dag_id="tpcdi_historical_load_parallel",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["tpc-di"],
    params=DAG_PARAMS,
)
def tpcdi_historical_load_parallel():
    # A fresh Spark Connect server per run (own event log, cold start); down is a
    # teardown: it stops the server even if a task failed.
    up = spark_server_up().as_setup()
    down = spark_server_down().as_teardown(setups=up)
    up >> record_run_metadata() >> t.historical_load_parallel() >> a.audit() >> down


tpcdi_historical_load_parallel()
