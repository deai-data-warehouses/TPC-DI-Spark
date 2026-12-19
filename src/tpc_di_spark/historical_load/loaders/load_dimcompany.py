import logging
from pathlib import Path

from pyspark.sql import SparkSession

from src.tpc_di_spark.historical_load.utils import execute_sql_file, validate_table

logger = logging.getLogger(__name__)

EXPECTED_COLUMNS = [
    "SK_CompanyID",
    "CompanyID",
    "Status",
    "Name",
    "Industry",
    "SPrating",
    "isLowGrade",
    "CEO",
    "AddressLine1",
    "AddressLine2",
    "PostalCode",
    "City",
    "StateProv",
    "Country",
    "Description",
    "FoundingDate",
    "IsCurrent",
    "BatchID",
    "EffectiveDate",
    "EndDate",
]

NOT_NULL_COLUMNS = [
    "SK_CompanyID",
    "CompanyID",
    "Status",
    "Name",
    "Industry",
    "CEO",
    "PostalCode",
    "City",
    "StateProv",
    "Description",
    "IsCurrent",
    "BatchID",
    "EffectiveDate",
    "EndDate",
]


def load_dimcompany(
    spark: SparkSession, settings, schema_path: str, insert_path: str
) -> None:
    """Load the DimCompany dimension table and log invalid SPrating alerts to DImessages."""
    logger.info("Starting DimCompany load")

    execute_sql_file(
        spark=spark, sql_path=Path(schema_path) / "create_dimcompany.sql"
    )
    logger.info("DimCompany table created successfully")

    execute_sql_file(
        spark=spark, sql_path=Path(insert_path) / "insert_dimcompany.sql"
    )
    logger.info("DimCompany data and DImessages alerts inserted successfully")

    if settings.run.debugging:
        expected_row_count = spark.table("DimCompany").count()
        validate_table(
            spark=spark,
            table_name="DimCompany",
            expected_columns=EXPECTED_COLUMNS,
            expected_row_count=expected_row_count,
            not_null_columns=NOT_NULL_COLUMNS,
        )
        alert_count = (
            spark.table("DImessages")
            .filter("MessageSource = 'DimCompany' AND MessageType = 'Alert'")
            .count()
        )
        logger.info("DimCompany alerts logged to DImessages: %d", alert_count)
