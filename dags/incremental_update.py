import sys
from pathlib import Path

from airflow.sdk import dag

# The src.* and config.* packages are imported from the repo root.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.orchestration import audit_tasks as a
from src.orchestration import incremental_update_tasks as t
from src.orchestration.run_metadata_tasks import record_run_metadata
from src.orchestration.spark_server_tasks import spark_server_down, spark_server_up
from src.orchestration.spark_task import DAG_PARAMS


@dag(
    dag_id="tpcdi_incremental_update",
    schedule=None,
    catchup=False,
    # Shares the warehouse with the historical load DAGs: never two runs at once.
    max_active_runs=1,
    tags=["tpc-di"],
    params=DAG_PARAMS,
    doc_md="""
Incremental Update (Batch 2, then Batch 3) on the warehouse that the last
`tpcdi_historical_load*` run left. Use the same `scale_factor` as that run.
Not idempotent: to run it again, run a historical load DAG first
(`attach_warehouse` fails otherwise).
""",
)
def tpcdi_incremental_update():
    # Batch 3 builds on Batch 2's results: the batches run in order.
    # A fresh Spark Connect server per run (own event log, cold start); down is a
    # teardown: it stops the server even if a task failed.
    up = spark_server_up().as_setup()
    down = spark_server_down().as_teardown(setups=up)
    (
        up
        >> record_run_metadata()
        >> t.attach_warehouse()
        >> t.incremental_batch(2)
        >> t.incremental_batch(3)
        >> a.audit(all_batches=True)
        >> down
    )


tpcdi_incremental_update()
