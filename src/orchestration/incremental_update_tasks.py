"""Incremental Update (Batch 2 and 3) Airflow tasks: one task per pipeline step.

The task group incremental_batch (at the end) declares the dependencies between them,
once per batch. A DAG that runs only the Incremental Update works on the warehouse a
tpcdi_historical_load* DAG run left behind: attach_warehouse is its first Spark task.
"""

import logging

from airflow.sdk import TaskGroup

from config.load_config import settings
from src.constant import (
    HISTORICAL_LOAD_SCHEMA_SCRIPTS_PATH,
    INCREMENTAL_UPDATE_SCRIPTS_PATH,
    SPARK_WAREHOUSE_LOCATION,
)
from src.incremental_update.incremental_update import _drop_incremental_temp_views
from src.incremental_update.loaders.load_dimaccount import load_dimaccount as _load_dimaccount
from src.incremental_update.loaders.load_dimcustomer import load_dimcustomer as _load_dimcustomer
from src.incremental_update.loaders.load_dimtrade import load_dimtrade as _load_dimtrade
from src.incremental_update.loaders.load_factcashbalances import (
    load_factcashbalances as _load_factcashbalances,
)
from src.incremental_update.loaders.load_factholdings import load_factholdings as _load_factholdings
from src.incremental_update.loaders.load_factmarkethistory import (
    load_factmarkethistory as _load_factmarkethistory,
)
from src.incremental_update.loaders.load_factwatches import load_factwatches as _load_factwatches
from src.incremental_update.loaders.load_prospect import load_prospect as _load_prospect
from src.incremental_update.loaders.load_prospect_latest_view import (
    load_prospect_latest_view as _load_prospect_latest_view,
)
from src.load_source.simple_files_loader import load_incremental_files
from src.orchestration import audit_tasks as a
from src.orchestration.spark_task import spark_task

logger = logging.getLogger(__name__)

TABLE_ARGS = dict(settings=settings, sql_path=INCREMENTAL_UPDATE_SCRIPTS_PATH)

# Every table the historical load creates (one create_<table>.sql each).
WAREHOUSE_TABLES = sorted(
    p.stem.removeprefix("create_") for p in HISTORICAL_LOAD_SCHEMA_SCRIPTS_PATH.glob("create_*.sql")
)


def _attach_warehouse(spark) -> None:
    """Make the historical load's tables visible to this run, and check they are Batch 1's.

    The Spark Connect server's catalog is in memory and shared by all its sessions: while
    the server is up, the tables a historical DAG run created are already registered.
    After a server restart the catalog is empty, but the Delta files are still in
    spark-warehouse/: they are registered again from there (as external tables).
    """
    registered = {t.name.lower() for t in spark.catalog.listTables() if not t.isTemporary}
    for table_dir in sorted(SPARK_WAREHOUSE_LOCATION.glob("*/_delta_log")):
        table_dir = table_dir.parent
        if table_dir.name.lower() not in registered:
            logger.info("Registering %s from %s", table_dir.name, table_dir)
            spark.sql(
                f'CREATE TABLE IF NOT EXISTS "{table_dir.name}" '
                f"USING DELTA LOCATION '{table_dir.as_posix()}'"
            )
            registered.add(table_dir.name.lower())

    missing = [t for t in WAREHOUSE_TABLES if t not in registered]
    if missing:
        raise RuntimeError(
            f"No historical load in {SPARK_WAREHOUSE_LOCATION}: missing tables {missing}. "
            "Run a tpcdi_historical_load DAG first."
        )

    # The incremental update is not idempotent (SCD2 updates, MERGE, running balances):
    # it must start from exactly the state Batch 1 left.
    last_batch = spark.sql("SELECT MAX(BatchID) AS b FROM DImessages").first()["b"]
    if last_batch != 1:
        raise RuntimeError(
            f"The warehouse's last batch is {last_batch}, expected 1 (a finished historical "
            "load). Batch 2 was already applied, or the historical load did not finish: "
            "run a tpcdi_historical_load DAG again first."
        )
    logger.info("Warehouse attached: %d tables, last batch 1", len(WAREHOUSE_TABLES))


attach_warehouse = spark_task(_attach_warehouse, task_id="attach_warehouse")


def _load_batch_files(spark, settings, batch_id: int) -> None:
    # Drop the previous batch's views first, so a missing file cannot leave a stale view.
    _drop_incremental_temp_views(spark=spark, settings=settings)
    load_incremental_files(spark=spark, settings=settings, batch_id=batch_id)
    meta = spark.sql("SELECT BatchID, BatchDate FROM stg_batch_meta LIMIT 1").first()
    if meta is None or meta["BatchDate"] is None:
        raise ValueError(f"Invalid stg_batch_meta for Batch {batch_id}: {meta}")
    logger.info("Batch %d staged (BatchDate=%s)", batch_id, meta["BatchDate"])


# One task per table, the same for both batches: incremental_batch adds each one once per
# batch, and its group's prefix tells them apart (batch2.load_dimcustomer, ...).
load_prospect_latest_view = spark_task(_load_prospect_latest_view, **TABLE_ARGS)
load_dimcustomer          = spark_task(_load_dimcustomer, **TABLE_ARGS)
load_dimaccount           = spark_task(_load_dimaccount, **TABLE_ARGS)
load_prospect             = spark_task(_load_prospect, **TABLE_ARGS)
load_dimtrade             = spark_task(_load_dimtrade, **TABLE_ARGS)
load_factcashbalances     = spark_task(_load_factcashbalances, **TABLE_ARGS)
load_factholdings         = spark_task(_load_factholdings, **TABLE_ARGS)
load_factwatches          = spark_task(_load_factwatches, **TABLE_ARGS)
load_factmarkethistory    = spark_task(_load_factmarkethistory, **TABLE_ARGS)


# Task group: one incremental batch, from loading its files to its validation.
# Call it inside a DAG, once per batch and in order: Batch 3 builds on Batch 2's results
# and reuses its stg_* view names.

def incremental_batch(batch_id: int) -> TaskGroup:
    """Batch ``batch_id``'s tasks, in a group named batch<batch_id>.

    Edges follow the tables each sql/*.sql script reads. Every task also reads
    stg_batch_meta, so all of them come after the batch's file load.
    """
    with TaskGroup(group_id=f"batch{batch_id}") as group:
        # The only task that depends on the batch: built here, with its batch_id.
        load_files = spark_task(
            _load_batch_files, task_id="load_incremental_files",
            settings=settings, batch_id=batch_id,
        )
        files = load_files()  # the batch's stg_* views and stg_batch_meta
        prospect_latest   = load_prospect_latest_view()
        dimcustomer       = load_dimcustomer()
        dimaccount        = load_dimaccount()
        prospect          = load_prospect()
        dimtrade          = load_dimtrade()
        factcashbalances  = load_factcashbalances()
        factholdings      = load_factholdings()
        factwatches       = load_factwatches()
        factmarkethistory = load_factmarkethistory()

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
    return group
