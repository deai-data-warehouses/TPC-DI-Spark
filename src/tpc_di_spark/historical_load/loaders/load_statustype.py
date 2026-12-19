from pyspark.sql import SparkSession

from src.tpc_di_spark.historical_load.utils import load_table_from_sql

EXPECTED_COLUMNS = ["ST_ID", "ST_NAME"]


def load_statustype(
    spark: SparkSession, settings, schema_path: str, insert_path: str
) -> None:
    """Load the StatusType reference table into the Data Warehouse."""
    load_table_from_sql(
        spark=spark,
        settings=settings,
        schema_path=schema_path,
        insert_path=insert_path,
        table_name="StatusType",
        source_view="stg_StatusType",
        expected_columns=EXPECTED_COLUMNS,
    )
