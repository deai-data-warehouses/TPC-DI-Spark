"""Historical Load (Batch 1) Airflow tasks: one task per pipeline step.

The task groups at the end (historical_load, historical_load_parallel) declare the
dependencies between them; the DAGs in dags/ only compose the groups, e.g.:

    from src.orchestration import historical_load_tasks as t

    record_run_metadata() >> t.historical_load() >> a.audit()

Each task's id is the name it has here, prefixed by its group's ("historical.").
"""

import logging

from airflow.sdk import TaskGroup, chain

from config.load_config import settings
from src.constant import (
    HISTORICAL_LOAD_INSERT_SCRIPTS_PATH,
    HISTORICAL_LOAD_SCHEMA_SCRIPTS_PATH,
    SPARK_WAREHOUSE_LOCATION,
    batch_path,
)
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
from src.orchestration import audit_tasks as a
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

initialize_warehouse_schemas = spark_task(
    _initialize_warehouse_schemas,
    schema_path=HISTORICAL_LOAD_SCHEMA_SCRIPTS_PATH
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


# Task groups: the whole Batch 1 stage, from the warehouse reset to its validation.
# Call one inside a DAG to add its tasks; >> on the group binds its first and last tasks.

def historical_load() -> TaskGroup:
    """Batch 1, one task after the other."""
    with TaskGroup(group_id="historical") as group:
        chain(
            reset_warehouse(),
            # Staging
            load_simple_files(),
            load_xml_files(),
            load_finwire_files(),
            # Phase 0
            initialize_warehouse_schemas(),
            a.run_validation_batch0(),
            # Transformations: dimension lookups by surrogate key, the order matters.
            load_dimessages(),
            load_industry(),
            load_statustype(),
            load_taxrate(),
            load_tradetype(),
            load_dimdate(),
            load_dimtime(),
            load_dimbroker(),
            load_dimcompany(),
            load_dimsecurity(),
            load_financial(),
            load_dimcustomer(),
            load_prospect(),
            load_factmarkethistory(),
            load_factwatches(),
            load_dimaccount(),
            load_dimtrade(),
            load_factholdings(),
            load_factcashbalances(),
            # Batch 1 validation
            a.run_validation_batch1(),
        )
    return group


def historical_load_parallel() -> TaskGroup:
    """Batch 1, each table after only the staging tasks and tables it reads."""
    with TaskGroup(group_id="historical") as group:
        reset = reset_warehouse()

        # Staging (independent of each other) and Phase 0.
        simple  = load_simple_files()
        xml     = load_xml_files()      # stg_customermgmt
        finwire = load_finwire_files()  # stg_finwire_cmp|sec|fin
        init    = initialize_warehouse_schemas()
        validation0 = a.run_validation_batch0()
        reset >> [simple, xml, finwire, init]
        init  >> validation0

        # Transformations
        dimessages        = load_dimessages()
        industry          = load_industry()
        statustype        = load_statustype()
        taxrate           = load_taxrate()
        tradetype         = load_tradetype()
        dimdate           = load_dimdate()
        dimtime           = load_dimtime()
        dimbroker         = load_dimbroker()
        dimcompany        = load_dimcompany()
        dimsecurity       = load_dimsecurity()
        financial         = load_financial()
        dimcustomer       = load_dimcustomer()
        prospect          = load_prospect()
        factmarkethistory = load_factmarkethistory()
        factwatches       = load_factwatches()
        dimaccount        = load_dimaccount()
        dimtrade          = load_dimtrade()
        factholdings      = load_factholdings()
        factcashbalances  = load_factcashbalances()

        tables = [
            dimessages, industry, statustype, taxrate, tradetype, dimdate, dimtime,
            dimbroker, dimcompany, dimsecurity, financial, dimcustomer, prospect,
            factmarkethistory, factwatches, dimaccount, dimtrade, factholdings,
            factcashbalances,
        ]

        # Each table: validation0 (the BatchID = 0 baseline must count empty tables),
        # then the staging tasks and the tables its insert_*.sql reads.
        validation0 >> dimessages

        # The most simple tables
        [validation0, simple] >> industry         # stg_Industry
        [validation0, simple] >> statustype       # stg_StatusType
        [validation0, simple] >> taxrate          # stg_TaxRate
        [validation0, simple] >> tradetype        # stg_TradeType
        [validation0, simple] >> dimdate          # stg_Date
        [validation0, simple] >> dimtime          # stg_Time

        # A little bit more complex (more dependencies)
        [validation0, simple, dimdate] >> dimbroker        # stg_HR

        # FINWIRE tables
        [validation0, simple, xml, statustype, taxrate] >> dimcustomer         # stg_customermgmt, stg_Prospect, stg_BatchDate
        [validation0, xml, dimbroker, dimcustomer] >> dimaccount               # stg_customermgmt
        [validation0, finwire, industry, statustype] >> dimcompany             # stg_finwire_cmp
        [validation0, finwire, dimcompany, statustype] >> dimsecurity          # stg_finwire_sec
        [validation0, finwire, dimcompany] >> financial                        # stg_finwire_fin
        [validation0, simple, dimcustomer, dimdate] >> prospect                # stg_Prospect, stg_BatchDate

        # Fact tables
        [validation0, simple, dimaccount, dimsecurity, dimdate, dimtime, statustype, tradetype] >> dimtrade  # stg_Trade, stg_TradeHistory
        [validation0, simple, dimcompany, dimsecurity, financial, dimdate] >> factmarkethistory  # stg_DailyMarket
        [validation0, simple, dimtrade] >> factholdings                        # stg_HoldingHistory
        [validation0, simple, dimaccount, dimdate] >> factcashbalances         # stg_CashTransaction
        [validation0, simple, dimcustomer, dimsecurity, dimdate] >> factwatches                  # stg_WatchHistory

        # Batch 1 validation, once every table is loaded.
        tables >> a.run_validation_batch1()
    return group
