import logging
import os
from pathlib import Path

from pyspark.sql import SparkSession

from src.historical_load.audit_runner import initialize_warehouse_schemas, run_validation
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


def _check_path_exists(name: str, path: str) -> None:
    """Check that a required environment variable is set.

    Raises:
        ValueError: If the environment variable is not set or empty.
    """

    if not path:
        raise ValueError(f"{name} is not set")


def run_historical_loader(spark: SparkSession, settings: dict) -> None:
    """Function to load all historical data into the Data Warehouse.
    It calls each individual loader function for each reference table and fact table.

    Args:
        spark (SparkSession): The Spark session of the TPCDI.
    """

    logger.info("========== Starting Historical load of reference tables ==========")

    schema_path = os.getenv("HISTORICAL_LOAD_SCHEMA_SCRIPTS_PATH")
    _check_path_exists("HISTORICAL_LOAD_SCHEMA_SCRIPTS_PATH", schema_path)
    insert_path = os.getenv("HISTORICAL_LOAD_INSERT_SCRIPTS_PATH")
    _check_path_exists("HISTORICAL_LOAD_INSERT_SCRIPTS_PATH", insert_path)
    audit_sql_path = Path(schema_path).parent / "audit"

    # Phase 0 (Init): Create all empty DW tables (including create_dimaccount.sql once merged)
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
    # Note: load_dimaccount(...) must run before load_dimtrade(...) once DimAccount is implemented.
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
