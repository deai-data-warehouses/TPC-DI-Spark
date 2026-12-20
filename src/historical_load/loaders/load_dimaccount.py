from pyspark.sql import SparkSession

from src.historical_load.utils import load_table_from_sql

EXPECTED_COLUMNS = [
    "SK_AccountID",
    "AccountID",
    "SK_BrokerID",
    "SK_CustomerID",
    "Status",
    "AccountDesc",
    "TaxStatus",
    "IsCurrent",
    "BatchID",
    "EffectiveDate",
    "EndDate"
]


def load_dimaccount(
    spark: SparkSession, settings, schema_path: str, insert_path: str
) -> None:
    """Load the DimAccount dimension table into the Data Warehouse."""
    load_table_from_sql(
        spark=spark,
        settings=settings,
        schema_path=schema_path,
        insert_path=insert_path,
        table_name="DimAccount",
        source_view="stg_customermgmt",
        expected_columns=EXPECTED_COLUMNS,
    )