from pyspark.sql import SparkSession

from src.tpc_di_spark.historical_load.utils import load_table_from_sql

EXPECTED_COLUMNS = ["TT_ID", "TT_NAME", "TT_IS_SELL", "TT_IS_MRKT"]


def load_tradetype(
    spark: SparkSession, settings, schema_path: str, insert_path: str
) -> None:
    """Load the TradeType reference table into the Data Warehouse."""
    load_table_from_sql(
        spark=spark,
        settings=settings,
        schema_path=schema_path,
        insert_path=insert_path,
        table_name="TradeType",
        source_view="stg_TradeType",
        expected_columns=EXPECTED_COLUMNS,
    )
