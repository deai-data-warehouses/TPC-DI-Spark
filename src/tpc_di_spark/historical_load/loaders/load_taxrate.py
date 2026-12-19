from pyspark.sql import SparkSession

from src.tpc_di_spark.historical_load.utils import load_table_from_sql

EXPECTED_COLUMNS = ["TX_ID", "TX_NAME", "TX_RATE"]


def load_taxrate(
    spark: SparkSession, settings, schema_path: str, insert_path: str
) -> None:
    """Load the TaxRate reference table into the Data Warehouse."""
    load_table_from_sql(
        spark=spark,
        settings=settings,
        schema_path=schema_path,
        insert_path=insert_path,
        table_name="TaxRate",
        source_view="stg_TaxRate",
        expected_columns=EXPECTED_COLUMNS,
    )
