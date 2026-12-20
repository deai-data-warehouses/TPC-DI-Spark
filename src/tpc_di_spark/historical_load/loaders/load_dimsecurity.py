import logging
from pathlib import Path

from pyspark.sql import SparkSession

from src.tpc_di_spark.historical_load.utils import execute_sql_file, validate_table

logger = logging.getLogger(__name__)

EXPECTED_COLUMNS = [
    "SK_SecurityID",
    "Symbol",
    "Issue",
    "Status",
    "Name",
    "ExchangeID",
    "SK_CompanyID",
    "SharesOutstanding",
    "FirstTrade",
    "FirstTradeOnExchange",
    "Dividend",
    "IsCurrent",
    "BatchID",
    "EffectiveDate",
    "EndDate",
]

NOT_NULL_COLUMNS = EXPECTED_COLUMNS


def load_dimsecurity(
    spark: SparkSession, settings, schema_path: str, insert_path: str
) -> None:
    """Load the DimSecurity history-tracking dimension."""
    logger.info("Starting DimSecurity load")

    execute_sql_file(
        spark=spark, sql_path=Path(schema_path) / "create_dimsecurity.sql"
    )
    logger.info("DimSecurity table created successfully")

    execute_sql_file(
        spark=spark, sql_path=Path(insert_path) / "insert_dimsecurity.sql"
    )
    logger.info("DimSecurity data inserted successfully")

    if settings.run.debugging:
        validate_table(
            spark=spark,
            table_name="DimSecurity",
            expected_columns=EXPECTED_COLUMNS,
            expected_row_count=spark.table("DimSecurity").count(),
            not_null_columns=NOT_NULL_COLUMNS,
        )
