"""Historical Load (Batch 1) Airflow tasks: one task per pipeline step.

The DAGs in dags/ only declare the dependencies between these tasks, e.g.:

    from src.orchestration import historical_load_tasks as t

    dimdate = t.load_dimdate()
    dimbroker = t.load_dimbroker()
    dimdate >> dimbroker

Each task's id is the name it has here.
"""

import logging

from config.load_config import settings
from src.constant import (
    AUDIT_SCRIPTS_PATH,
    HISTORICAL_LOAD_INSERT_SCRIPTS_PATH,
    HISTORICAL_LOAD_SCHEMA_SCRIPTS_PATH,
    SPARK_WAREHOUSE_LOCATION,
    batch_path,
)
from src.audit import audit_runner
from src.audit.load_audit import load_audit as _load_audit
from src.historical_load.historical_loader import initialize_warehouse_schemas as _initialize_warehouse_schemas
from src.historical_load.loaders.load_dimaccount import load_dimaccount as _load_dimaccount
from src.historical_load.loaders.load_dimbroker import load_dimbroker as _load_dimbroker
from src.historical_load.loaders.load_dimcompany import load_dimcompany as _load_dimcompany
from src.historical_load.loaders.load_dimcustomer import load_dimcustomer as _load_dimcustomer
from src.historical_load.loaders.load_dimdate import load_dimdate as _load_dimdate
from src.historical_load.loaders.load_dimessages import load_dimessages as _load_dimessages
from src.historical_load.loaders.load_dimsecurity import load_dimsecurity as _load_dimsecurity
from src.historical_load.loaders.load_dimtime import load_dimtime as _load_dimtime
from src.historical_load.loaders.load_dimtrade import load_dimtrade as _load_dimtrade
from src.historical_load.loaders.load_factcashbalances import (
    load_factcashbalances as _load_factcashbalances,
)
from src.historical_load.loaders.load_factholdings import load_factholdings as _load_factholdings
from src.historical_load.loaders.load_factmarkethistory import (
    load_factmarkethistory as _load_factmarkethistory,
)
from src.historical_load.loaders.load_factwatches import load_factwatches as _load_factwatches
from src.historical_load.loaders.load_financial import load_financial as _load_financial
from src.historical_load.loaders.load_industry import load_industry as _load_industry
from src.historical_load.loaders.load_prospect import load_prospect as _load_prospect
from src.historical_load.loaders.load_statustype import load_statustype as _load_statustype
from src.historical_load.loaders.load_taxrate import load_taxrate as _load_taxrate
from src.historical_load.loaders.load_tradetype import load_tradetype as _load_tradetype
from src.load_source import finwire_loader, simple_files_loader, xml_loader
from src.orchestration.spark_task import spark_task
from src.runner.utils import reset_warehouse as _reset_warehouse_dir

logger = logging.getLogger(__name__)

TABLE_ARGS = dict(
    settings=settings,
    schema_path=HISTORICAL_LOAD_SCHEMA_SCRIPTS_PATH,
    insert_path=HISTORICAL_LOAD_INSERT_SCRIPTS_PATH,
)


def _drop_and_reset_warehouse(spark, settings):
    # Fail before deleting anything if this run's scale factor has no data.
    source_dir = batch_path(settings.run.scale_factor, 1)
    logger.info("Scale factor %d: reading %s", settings.run.scale_factor, source_dir)
    # The server's catalog is in memory and outlives the tables' folders: drop the
    # tables first, or the next CREATE TABLE finds a stale entry.
    for table in spark.catalog.listTables():
        if not table.isTemporary:
            spark.sql(f'DROP TABLE IF EXISTS "{table.name}"')
    _reset_warehouse_dir(warehouse_path=SPARK_WAREHOUSE_LOCATION)


# Reset
reset_warehouse = spark_task(
    _drop_and_reset_warehouse, task_id="reset_warehouse", settings=settings
)

# Staging: stg_* temp views
load_simple_files  = spark_task(simple_files_loader.load_simple_files, settings=settings)
load_xml_files     = spark_task(xml_loader.load_xml_files, settings=settings)
load_finwire_files = spark_task(finwire_loader.load_finwire_files, settings=settings)

# Phase 0: empty tables and the BatchID = 0 baseline
initialize_warehouse_schemas = spark_task(
    _initialize_warehouse_schemas,
    schema_path=HISTORICAL_LOAD_SCHEMA_SCRIPTS_PATH
)
run_validation_batch0 = spark_task(
    audit_runner.run_validation,
    task_id="run_validation_batch0",
    audit_sql_path=AUDIT_SCRIPTS_PATH,
)

# Transformations: one task per warehouse table
load_dimessages        = spark_task(_load_dimessages, **TABLE_ARGS)
load_industry          = spark_task(_load_industry, **TABLE_ARGS)
load_statustype        = spark_task(_load_statustype, **TABLE_ARGS)
load_taxrate           = spark_task(_load_taxrate, **TABLE_ARGS)
load_tradetype         = spark_task(_load_tradetype, **TABLE_ARGS)
load_dimdate           = spark_task(_load_dimdate, **TABLE_ARGS)
load_dimtime           = spark_task(_load_dimtime, **TABLE_ARGS)
load_dimbroker         = spark_task(_load_dimbroker, **TABLE_ARGS)
load_dimcompany        = spark_task(_load_dimcompany, **TABLE_ARGS)
load_dimsecurity       = spark_task(_load_dimsecurity, **TABLE_ARGS)
load_financial         = spark_task(_load_financial, **TABLE_ARGS)
load_dimcustomer       = spark_task(_load_dimcustomer, **TABLE_ARGS)
load_prospect          = spark_task(_load_prospect, **TABLE_ARGS)
load_factmarkethistory = spark_task(_load_factmarkethistory, **TABLE_ARGS)
load_factwatches       = spark_task(_load_factwatches, **TABLE_ARGS)
load_dimaccount        = spark_task(_load_dimaccount, **TABLE_ARGS)
load_dimtrade          = spark_task(_load_dimtrade, **TABLE_ARGS)
load_factholdings      = spark_task(_load_factholdings, **TABLE_ARGS)
load_factcashbalances  = spark_task(_load_factcashbalances, **TABLE_ARGS)

# Batch 1 validation
run_validation_batch1 = spark_task(
    audit_runner.run_validation,
    task_id="run_validation_batch1",
    audit_sql_path=AUDIT_SCRIPTS_PATH,
)

# Audit. run_audit is the last task of the run: it releases the Spark Connect session.
load_audit = spark_task(_load_audit, settings=settings)
run_audit  = spark_task(audit_runner.run_audit, release=True, audit_sql_path=AUDIT_SCRIPTS_PATH)
