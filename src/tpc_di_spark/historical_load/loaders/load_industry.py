from pyspark.sql import SparkSession

from src.tpc_di_spark.historical_load.utils import load_table_from_sql

EXPECTED_COLUMNS = ["IN_ID", "IN_NAME", "IN_SC_ID"]


def load_industry(
    spark: SparkSession, settings, schema_path: str, insert_path: str
) -> None:
    """Load the Industry reference table into the Data Warehouse."""
    load_table_from_sql(
        spark=spark,
        settings=settings,
        schema_path=schema_path,
        insert_path=insert_path,
        table_name="Industry",
        source_view="stg_industry",
        expected_columns=EXPECTED_COLUMNS,
    )
