from pyspark.sql import SparkSession

from src.historical_load.utils import load_table_from_sql

EXPECTED_COLUMNS = [
    "SK_TimeID",
    "TimeValue",
    "HourID",
    "HourDesc",
    "MinuteID",
    "MinuteDesc",
    "SecondID",
    "SecondDesc",
    "MarketHoursFlag",
    "OfficeHoursFlag",
]

NOT_NULL_COLUMNS = [
    "SK_TimeID",
    "TimeValue",
    "HourID",
    "HourDesc",
    "MinuteID",
    "MinuteDesc",
    "SecondID",
    "SecondDesc",
]


def load_dimtime(
    spark: SparkSession, settings, schema_path: str, insert_path: str
) -> None:
    """Load the DimTime dimension table into the Data Warehouse."""
    load_table_from_sql(
        spark=spark,
        settings=settings,
        schema_path=schema_path,
        insert_path=insert_path,
        table_name="DimTime",
        source_view="stg_Time",
        expected_columns=EXPECTED_COLUMNS,
        not_null_columns=NOT_NULL_COLUMNS,
    )
