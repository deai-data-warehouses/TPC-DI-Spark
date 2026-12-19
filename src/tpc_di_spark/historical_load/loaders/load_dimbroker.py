import logging
from pathlib import Path

from pyspark.sql import SparkSession

from src.tpc_di_spark.historical_load.utils import execute_sql_file, validate_table

logger = logging.getLogger(__name__)

EXPECTED_COLUMNS = [
    "SK_BrokerID",
    "BrokerID",
    "ManagerID",
    "FirstName",
    "LastName",
    "MiddleInitial",
    "Branch",
    "Office",
    "Phone",
    "IsCurrent",
    "BatchID",
    "EffectiveDate",
    "EndDate",
]

NOT_NULL_COLUMNS = [
    "SK_BrokerID",
    "BrokerID",
    "ManagerID",
    "FirstName",
    "LastName",
    "IsCurrent",
    "BatchID",
    "EffectiveDate",
    "EndDate",
]


def load_dimbroker(
    spark: SparkSession, settings, schema_path: str, insert_path: str
) -> None:
    """Load the DimBroker dimension table into the Data Warehouse."""
    if settings.run.debugging:
        expected_row_count = (
            spark.table("stg_HR")
            .filter("CAST(EmployeeJobCode AS INT) = 314")
            .count()
        )

    logger.info("Starting DimBroker load")

    execute_sql_file(
        spark=spark, sql_path=Path(schema_path) / "create_dimbroker.sql"
    )
    logger.info("DimBroker table created successfully")

    execute_sql_file(
        spark=spark, sql_path=Path(insert_path) / "insert_dimbroker.sql"
    )
    logger.info("DimBroker data inserted successfully")

    if settings.run.debugging:
        validate_table(
            spark=spark,
            table_name="DimBroker",
            expected_columns=EXPECTED_COLUMNS,
            expected_row_count=expected_row_count,
            not_null_columns=NOT_NULL_COLUMNS,
        )
