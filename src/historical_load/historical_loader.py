import logging

from pathlib import Path
from pyspark.sql import SparkSession
from src.historical_load.utils import execute_sql_file

from src.constant import (
    AUDIT_SCRIPTS_PATH,
    HISTORICAL_LOAD_INSERT_SCRIPTS_PATH,
    HISTORICAL_LOAD_SCHEMA_SCRIPTS_PATH,
)
from src.audit.audit_runner import run_validation
from src.historical_load.loaders.load_dimaccount import load_dimaccount
from src.historical_load.loaders.load_dimbroker import load_dimbroker
from src.historical_load.loaders.load_dimcompany import load_dimcompany
from src.historical_load.loaders.load_dimcustomer import load_dimcustomer
from src.historical_load.loaders.load_dimdate import load_dimdate
from src.historical_load.loaders.load_dimessages import load_dimessages
from src.historical_load.loaders.load_dimsecurity import load_dimsecurity
from src.historical_load.loaders.load_dimtime import load_dimtime
from src.historical_load.loaders.load_dimtrade import load_dimtrade
from src.historical_load.loaders.load_factcashbalances import load_factcashbalances
from src.historical_load.loaders.load_factholdings import load_factholdings
from src.historical_load.loaders.load_factmarkethistory import load_factmarkethistory
from src.historical_load.loaders.load_factwatches import load_factwatches
from src.historical_load.loaders.load_financial import load_financial
from src.historical_load.loaders.load_industry import load_industry
from src.historical_load.loaders.load_prospect import load_prospect
from src.historical_load.loaders.load_statustype import load_statustype
from src.historical_load.loaders.load_taxrate import load_taxrate
from src.historical_load.loaders.load_tradetype import load_tradetype

logger = logging.getLogger(__name__)


def initialize_warehouse_schemas(spark: SparkSession, schema_path: str | Path) -> None:
    """Create all empty warehouse tables prior to Phase 0 validation.

    TPC-DI requires an empty-warehouse baseline (BatchID = 0) in DImessages
    before Batch 1 starts, because tpcdi_validation.sql queries every table
    and tpcdi_audit.sql computes per-batch additions as Batch N - Batch (N-1).
    """
    schema_dir = Path(schema_path)
    ddl_files = sorted(schema_dir.glob("create_*.sql"))
    if not ddl_files:
        raise FileNotFoundError(f"No create_*.sql files found in {schema_dir}")

    logger.info("Initializing %d warehouse table schemas (Phase 0)", len(ddl_files))
    for ddl_file in ddl_files:
        execute_sql_file(spark=spark, sql_path=ddl_file)


def run_historical_loader(spark: SparkSession, settings: dict) -> None:
    """Function to load all historical data into the Data Warehouse.
    It calls each individual loader function for each reference table and fact table.

    Args:
        spark (SparkSession): The Spark session of the TPCDI.
    """

    logger.info("========== Starting Historical load of reference tables ==========")

    schema_path = HISTORICAL_LOAD_SCHEMA_SCRIPTS_PATH
    insert_path = HISTORICAL_LOAD_INSERT_SCRIPTS_PATH
    audit_sql_path = AUDIT_SCRIPTS_PATH

    # Phase 0 (Init): Create all empty DW tables
    # and record the empty BatchID=0 validation baseline + PCR before Batch 1 loads.
    initialize_warehouse_schemas(spark=spark, schema_path=schema_path)
    run_validation(spark=spark, audit_sql_path=audit_sql_path)

    load_dimessages(
        spark=spark, settings=settings, schema_path=schema_path, insert_path=insert_path
    )
    load_industry(
        spark=spark, settings=settings, schema_path=schema_path, insert_path=insert_path
    )
    load_statustype(
        spark=spark, settings=settings, schema_path=schema_path, insert_path=insert_path
    )
    load_taxrate(
        spark=spark, settings=settings, schema_path=schema_path, insert_path=insert_path
    )
    load_tradetype(
        spark=spark, settings=settings, schema_path=schema_path, insert_path=insert_path
    )
    load_dimdate(
        spark=spark, settings=settings, schema_path=schema_path, insert_path=insert_path
    )
    load_dimtime(
        spark=spark, settings=settings, schema_path=schema_path, insert_path=insert_path
    )
    load_dimbroker(
        spark=spark, settings=settings, schema_path=schema_path, insert_path=insert_path
    )
    load_dimcompany(
        spark=spark, settings=settings, schema_path=schema_path, insert_path=insert_path
    )
    load_dimsecurity(
        spark=spark, settings=settings, schema_path=schema_path, insert_path=insert_path
    )
    load_financial(
        spark=spark, settings=settings, schema_path=schema_path, insert_path=insert_path
    )
    load_dimcustomer(
        spark=spark, settings=settings, schema_path=schema_path, insert_path=insert_path
    )
    load_prospect(
        spark=spark, settings=settings, schema_path=schema_path, insert_path=insert_path
    )
    load_factmarkethistory(
        spark=spark, settings=settings, schema_path=schema_path, insert_path=insert_path
    )
    load_factwatches(
        spark=spark, settings=settings, schema_path=schema_path, insert_path=insert_path
    )
    load_dimaccount(
        spark=spark, settings=settings, schema_path=schema_path, insert_path=insert_path
    )
    # DimTrade looks up DimAccount surrogate keys, so DimAccount must load first.
    load_dimtrade(
        spark=spark, settings=settings, schema_path=schema_path, insert_path=insert_path
    )
    load_factholdings(
        spark=spark, settings=settings, schema_path=schema_path, insert_path=insert_path
    )
    # Also depends on DimAccount running beforehand.
    load_factcashbalances(
        spark=spark, settings=settings, schema_path=schema_path, insert_path=insert_path
    )

    # Phase 1 Validation: Snapshot Batch 1 row counts, joined fact counts, and PCR in DImessages.
    run_validation(spark=spark, audit_sql_path=audit_sql_path)

    logger.info("========== Completed Historical load of reference tables ==========")
