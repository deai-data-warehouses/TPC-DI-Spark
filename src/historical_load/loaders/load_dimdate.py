from pyspark.sql import SparkSession

from src.historical_load.utils import load_table_from_sql

EXPECTED_COLUMNS = [
    "SK_DateID",
    "DateValue",
    "DateDesc",
    "CalendarYearID",
    "CalendarYearDesc",
    "CalendarQtrID",
    "CalendarQtrDesc",
    "CalendarMonthID",
    "CalendarMonthDesc",
    "CalendarWeekID",
    "CalendarWeekDesc",
    "DayOfWeekNum",
    "DayOfWeekDesc",
    "FiscalYearID",
    "FiscalYearDesc",
    "FiscalQtrID",
    "FiscalQtrDesc",
    "HolidayFlag",
]

NOT_NULL_COLUMNS = [
    "SK_DateID",
    "DateValue",
    "DateDesc",
    "CalendarYearID",
    "CalendarYearDesc",
    "CalendarQtrID",
    "CalendarQtrDesc",
    "CalendarMonthID",
    "CalendarMonthDesc",
    "CalendarWeekID",
    "CalendarWeekDesc",
    "DayOfWeekNum",
    "DayOfWeekDesc",
    "FiscalYearID",
    "FiscalYearDesc",
    "FiscalQtrID",
    "FiscalQtrDesc",
]


def load_dimdate(
    spark: SparkSession, settings, schema_path: str, insert_path: str
) -> None:
    """Load the DimDate dimension table into the Data Warehouse."""
    load_table_from_sql(
        spark=spark,
        settings=settings,
        schema_path=schema_path,
        insert_path=insert_path,
        table_name="DimDate",
        source_view="stg_Date",
        expected_columns=EXPECTED_COLUMNS,
        not_null_columns=NOT_NULL_COLUMNS,
    )
