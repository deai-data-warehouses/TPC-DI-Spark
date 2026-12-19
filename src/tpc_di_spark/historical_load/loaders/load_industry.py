import logging
from pathlib import Path

from pyspark.sql import SparkSession

from config.load_config import settings
from src.tpc_di_spark.historical_load.utils import execute_sql_file

logger = logging.getLogger(__name__)


EXPECTED_COLUMNS = ["IN_ID", "IN_NAME", "IN_SC_ID"]


def validate_industry(
    spark: SparkSession,
    expected_row_count: int
) -> None:
    """
    Validate the Industry table after loading.
    """

    table_name = "Industry"

    logger.info("Starting Industry post-load validation")

    # 1. Check that the target table exists.
    if not spark.catalog.tableExists(table_name):
        raise ValueError(f"Table {table_name} does not exist")

    df = spark.table(table_name)

    # 2. Validate columns.
    actual_columns = df.columns

    if actual_columns != EXPECTED_COLUMNS:
        raise ValueError(
            f"Invalid Industry schema. "
            f"Expected {EXPECTED_COLUMNS}, got {actual_columns}"
        )

    # 3. Validate row count.
    actual_row_count = df.count()

    if actual_row_count != expected_row_count:
        raise ValueError(
            f"Invalid Industry row count. "
            f"Expected {expected_row_count}, got {actual_row_count}"
        )

    # 4. Validate null values.
    null_counts = df.selectExpr(
        *[
            f"SUM(CASE WHEN `{column}` IS NULL THEN 1 ELSE 0 END) "
            f"AS `{column}`"
            for column in EXPECTED_COLUMNS
        ]
    ).first().asDict()

    for column, null_count in null_counts.items():
        if null_count > 0:
            raise ValueError(
                f"Column {column} contains {null_count} NULL values"
            )

    logger.info(
        "Industry validation successful: %d rows, %d columns",
        actual_row_count,
        len(actual_columns)
    )


def load_industry(spark: SparkSession, schema_path: str, insert_path: str) -> None:
    """
    Load the Industry reference table into the Data Warehouse.
    """
    if settings.run.debugging:
        expected_row_count = spark.table("stg_industry").count()
    
    logger.info("Starting Industry load")

    # Create table using the schema script
    schema_industry_path = Path(schema_path) / "create_industry.sql"
    if not schema_industry_path.is_file():
        raise FileNotFoundError(f"Schema script not found: {schema_industry_path}")
    execute_sql_file(spark=spark, sql_path=schema_industry_path)
    logger.info("Industry table created successfully")

    # Insert data into the table using the insert script
    insert_industry_path = Path(insert_path) / "insert_industry.sql"
    if not insert_industry_path.is_file():
        raise FileNotFoundError(f"Insert script not found: {insert_industry_path}")
    execute_sql_file(spark=spark, sql_path=insert_industry_path)
    logger.info("Industry data inserted successfully")

    if settings.run.debugging:
        # Validate the Industry table after loading
        validate_industry(spark=spark, expected_row_count=expected_row_count)

