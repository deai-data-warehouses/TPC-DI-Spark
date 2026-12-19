import logging
from pathlib import Path

from pyspark.sql import SparkSession

from src.tpc_di_spark.historical_load.utils import execute_sql_file

logger = logging.getLogger(__name__)


def load_dimessages(
    spark: SparkSession, settings, schema_path: str, insert_path: str
) -> None:
    """Create the DImessages audit/event table in the Data Warehouse.

    Individual table loaders (e.g. DimCompany, DimCustomer, DimTrade) append
    Alert/Status records to DImessages during their load.
    """
    logger.info("Creating DImessages table")
    execute_sql_file(
        spark=spark, sql_path=Path(schema_path) / "create_dimessages.sql"
    )
    logger.info("DImessages table created successfully")
