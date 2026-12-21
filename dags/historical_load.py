import sys
from pathlib import Path

from airflow.sdk import chain, dag

# The src.* and config.* packages are imported from the repo root.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.orchestration import historical_load_tasks as t  # noqa: E402
from src.orchestration.spark_task import DAG_PARAMS  # noqa: E402


@dag(
    dag_id="tpcdi_historical_load",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["tpc-di"],
    params=DAG_PARAMS,
)
def tpcdi_historical_load():
    chain(
        t.reset_warehouse(),
        # Staging
        t.load_simple_files(),
        t.load_xml_files(),
        t.load_finwire_files(),
        # Phase 0
        t.initialize_warehouse_schemas(),
        # t.run_validation_batch0(),
        # Transformations: dimension lookups by surrogate key, the order matters.
        t.load_dimessages(),
        t.load_industry(),
        t.load_statustype(),
        t.load_taxrate(),
        t.load_tradetype(),
        t.load_dimdate(),
        t.load_dimtime(),
        t.load_dimbroker(),
        t.load_dimcompany(),
        t.load_dimsecurity(),
        t.load_financial(),
        t.load_dimcustomer(),
        t.load_prospect(),
        t.load_factmarkethistory(),
        t.load_factwatches(),
        t.load_dimaccount(),
        t.load_dimtrade(),
        t.load_factholdings(),
        t.load_factcashbalances(),
        # Batch 1 validation and audit
        # t.run_validation_batch1(),
        t.load_audit(),
        t.run_audit(),
    )


tpcdi_historical_load()
