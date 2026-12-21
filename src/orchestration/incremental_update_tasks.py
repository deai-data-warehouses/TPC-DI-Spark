"""Incremental Update (Batch 2 and 3) Airflow tasks: one task per pipeline step.

The DAG in dags/incremental_update.py declares the dependencies between them. It runs
on the warehouse a tpcdi_historical_load* DAG run left behind: attach_warehouse is its
first Spark task.
"""

import logging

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


# Batch 2
load_incremental_files_batch2 = spark_task(
    _load_batch_files, task_id="load_incremental_files_batch2", settings=settings, batch_id=2
)
load_prospect_latest_view_batch2 = spark_task(
    _load_prospect_latest_view, task_id="load_prospect_latest_view_batch2", **TABLE_ARGS
)
load_dimcustomer_batch2       = spark_task(_load_dimcustomer, task_id="load_dimcustomer_batch2", **TABLE_ARGS)
load_dimaccount_batch2        = spark_task(_load_dimaccount, task_id="load_dimaccount_batch2", **TABLE_ARGS)
load_prospect_batch2          = spark_task(_load_prospect, task_id="load_prospect_batch2", **TABLE_ARGS)
load_dimtrade_batch2          = spark_task(_load_dimtrade, task_id="load_dimtrade_batch2", **TABLE_ARGS)
load_factcashbalances_batch2  = spark_task(_load_factcashbalances, task_id="load_factcashbalances_batch2", **TABLE_ARGS)
load_factholdings_batch2      = spark_task(_load_factholdings, task_id="load_factholdings_batch2", **TABLE_ARGS)
load_factwatches_batch2       = spark_task(_load_factwatches, task_id="load_factwatches_batch2", **TABLE_ARGS)
load_factmarkethistory_batch2 = spark_task(_load_factmarkethistory, task_id="load_factmarkethistory_batch2", **TABLE_ARGS)

# Batch 3
load_incremental_files_batch3 = spark_task(
    _load_batch_files, task_id="load_incremental_files_batch3", settings=settings, batch_id=3
)
load_prospect_latest_view_batch3 = spark_task(
    _load_prospect_latest_view, task_id="load_prospect_latest_view_batch3", **TABLE_ARGS
)
load_dimcustomer_batch3       = spark_task(_load_dimcustomer, task_id="load_dimcustomer_batch3", **TABLE_ARGS)
load_dimaccount_batch3        = spark_task(_load_dimaccount, task_id="load_dimaccount_batch3", **TABLE_ARGS)
load_prospect_batch3          = spark_task(_load_prospect, task_id="load_prospect_batch3", **TABLE_ARGS)
load_dimtrade_batch3          = spark_task(_load_dimtrade, task_id="load_dimtrade_batch3", **TABLE_ARGS)
load_factcashbalances_batch3  = spark_task(_load_factcashbalances, task_id="load_factcashbalances_batch3", **TABLE_ARGS)
load_factholdings_batch3      = spark_task(_load_factholdings, task_id="load_factholdings_batch3", **TABLE_ARGS)
load_factwatches_batch3       = spark_task(_load_factwatches, task_id="load_factwatches_batch3", **TABLE_ARGS)
load_factmarkethistory_batch3 = spark_task(_load_factmarkethistory, task_id="load_factmarkethistory_batch3", **TABLE_ARGS)
