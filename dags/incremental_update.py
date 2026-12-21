import sys
from pathlib import Path

from airflow.sdk import dag

# The src.* and config.* packages are imported from the repo root.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.orchestration import audit_tasks as a
from src.orchestration import incremental_update_tasks as t
from src.orchestration.run_metadata_tasks import record_run_metadata
from src.orchestration.spark_task import DAG_PARAMS


def _batch(batch_id: int, upstream):
    """Add one incremental batch's tasks after ``upstream``; return its validation task.

    Edges follow the tables each sql/*.sql script reads. Every task also reads
    stg_batch_meta, so all of them come after the batch's file load.
    """
    def task(name: str):
        return getattr(t, f"{name}_batch{batch_id}")()

    files             = task("load_incremental_files")
    prospect_latest   = task("load_prospect_latest_view")
    dimcustomer       = task("load_dimcustomer")
    dimaccount        = task("load_dimaccount")
    prospect          = task("load_prospect")
    dimtrade          = task("load_dimtrade")
    factcashbalances  = task("load_factcashbalances")
    factholdings      = task("load_factholdings")
    factwatches       = task("load_factwatches")
    factmarkethistory = task("load_factmarkethistory")

    upstream >> files
    files >> [prospect_latest, factmarkethistory]       # stg_DailyMarket, unchanged dims
    prospect_latest >> dimcustomer                      # stg_Customer, stg_prospect_latest
    dimcustomer >> [dimaccount, factwatches, prospect]
    # Prospect's MERGE changes the table stg_prospect_latest is a (lazy) view over:
    # it must run after every reader of that view (DimCustomer, above).
    dimaccount >> [dimtrade, factcashbalances]          # stg_Trade, stg_CashTransaction
    dimtrade >> factholdings                            # stg_HoldingHistory

    # tpcdi_validation.sql logs under MAX(BatchID) in DImessages, so it must run after
    # every task of this batch and before any task of the next one.
    validation = getattr(a, f"run_validation_batch{batch_id}")()
    [dimaccount, prospect, dimtrade, factcashbalances, factholdings,
     factwatches, factmarkethistory] >> validation
    return validation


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
    attach = t.attach_warehouse()
    record_run_metadata() >> attach

    # Batch 3 builds on Batch 2's results and reuses its stg_* view names.
    validation2 = _batch(2, upstream=attach)
    validation3 = _batch(3, upstream=validation2)

    validation3 >> a.load_audit_all_batches() >> a.run_audit()


tpcdi_incremental_update()
