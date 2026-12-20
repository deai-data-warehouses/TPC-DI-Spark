import logging
from pathlib import Path

from pyspark.sql import SparkSession

from src.historical_load.utils import execute_sql_file, validate_table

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

        issues = spark.sql(
            """
            SELECT
                COUNT(*) - COUNT(DISTINCT SK_BrokerID) AS duplicate_sk_count,
                SUM(CASE WHEN BatchID <> 1 THEN 1 ELSE 0 END) AS non_batch1_count,
                SUM(CASE WHEN IsCurrent <> TRUE THEN 1 ELSE 0 END) AS non_current_count,
                SUM(CASE WHEN EndDate <> DATE('9999-12-31') THEN 1 ELSE 0 END) AS bad_enddate_count,
                SUM(CASE WHEN EffectiveDate <> (SELECT MIN(DateValue) FROM DimDate) THEN 1 ELSE 0 END) AS bad_effectivedate_count
            FROM DimBroker
            """
        ).first()

        if issues["duplicate_sk_count"] > 0:
            raise ValueError(
                f"DimBroker has {issues['duplicate_sk_count']} duplicate SK_BrokerID values"
            )
        if issues["non_batch1_count"] > 0:
            raise ValueError(
                f"DimBroker has {issues['non_batch1_count']} rows with BatchID <> 1"
            )
        if issues["non_current_count"] > 0:
            raise ValueError(
                f"DimBroker has {issues['non_current_count']} rows with IsCurrent <> TRUE"
            )
        if issues["bad_enddate_count"] > 0:
            raise ValueError(
                f"DimBroker has {issues['bad_enddate_count']} rows with EndDate <> 9999-12-31"
            )
        if issues["bad_effectivedate_count"] > 0:
            raise ValueError(
                f"DimBroker has {issues['bad_effectivedate_count']} rows whose EffectiveDate does not match MIN(DimDate.DateValue)"
            )
