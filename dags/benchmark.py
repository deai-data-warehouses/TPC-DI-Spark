import sys
from pathlib import Path

from airflow.sdk import dag

# The src.* and config.* packages are imported from the repo root.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.orchestration import audit_tasks as a
from src.orchestration import historical_load_tasks as h
from src.orchestration import incremental_update_tasks as i
from src.orchestration.run_metadata_tasks import record_run_metadata
from src.orchestration.spark_server_tasks import spark_server_down, spark_server_up
from src.orchestration.spark_task import DAG_PARAMS


@dag(
    dag_id="tpcdi_benchmark",
    schedule=None,
    catchup=False,
    # Shares the warehouse with the other tpcdi_* DAGs: never two runs at once.
    max_active_runs=1,
    tags=["tpc-di"],
    params=DAG_PARAMS,
    doc_md="""
The whole TPC-DI benchmark in one run: Historical Load (Batch 1, parallel),
Incremental Update (Batch 2, then Batch 3) and the audit of the three batches.
Starts from an empty warehouse (`reset_warehouse`), so it can be run again.
""",
)
def tpcdi_benchmark():
    # Same Spark Connect session for every task: the incremental batches see the
    # tables Batch 1 created, so attach_warehouse is not needed.
    # Batch 3 builds on Batch 2's results: the batches run in order.
    # A fresh Spark Connect server per run (own event log, cold start); down is a
    # teardown: it stops the server even if a task failed.
    up = spark_server_up().as_setup()
    down = spark_server_down().as_teardown(setups=up)
    (
        up
        >> record_run_metadata()
        >> h.historical_load_parallel()
        >> i.incremental_batch(2)
        >> i.incremental_batch(3)
        >> a.audit(all_batches=True)
        >> down
    )


tpcdi_benchmark()
