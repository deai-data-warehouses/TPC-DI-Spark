from pyspark.sql import SparkSession

from src.tpc_di_spark.historical_load.utils import load_table_from_sql

EXPECTED_COLUMNS = [
    "SK_CompanyID",
    "FI_YEAR",
    "FI_QTR",
    "FI_QTR_START_DATE",
    "FI_REVENUE",
    "FI_NET_EARN",
    "FI_BASIC_EPS",
    "FI_DILUT_EPS",
    "FI_MARGIN",
    "FI_INVENTORY",
    "FI_ASSETS",
    "FI_LIABILITY",
    "FI_OUT_BASIC",
    "FI_OUT_DILUT",
]


def load_financial(
    spark: SparkSession, settings, schema_path: str, insert_path: str
) -> None:
    """Load the Financial table from FINWIRE financial records."""
    load_table_from_sql(
        spark=spark,
        settings=settings,
        schema_path=schema_path,
        insert_path=insert_path,
        table_name="Financial",
        source_view="stg_finwire_fin",
        expected_columns=EXPECTED_COLUMNS,
    )