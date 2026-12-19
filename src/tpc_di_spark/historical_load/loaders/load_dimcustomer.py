import logging
from pathlib import Path

from pyspark.sql import SparkSession

from src.tpc_di_spark.historical_load.utils import execute_sql_file, validate_table

logger = logging.getLogger(__name__)

EXPECTED_COLUMNS = [
    "SK_CustomerID",
    "CustomerID",
    "TaxID",
    "Status",
    "LastName",
    "FirstName",
    "MiddleInitial",
    "Gender",
    "Tier",
    "DOB",
    "AddressLine1",
    "AddressLine2",
    "PostalCode",
    "City",
    "StateProv",
    "Country",
    "Phone1",
    "Phone2",
    "Phone3",
    "Email1",
    "Email2",
    "NationalTaxRateDesc",
    "NationalTaxRate",
    "LocalTaxRateDesc",
    "LocalTaxRate",
    "AgencyID",
    "CreditRating",
    "NetWorth",
    "MarketingNameplate",
    "IsCurrent",
    "BatchID",
    "EffectiveDate",
    "EndDate",
]

NOT_NULL_COLUMNS = [
    "SK_CustomerID",
    "CustomerID",
    "TaxID",
    "Status",
    "LastName",
    "FirstName",
    "DOB",
    "AddressLine1",
    "PostalCode",
    "City",
    "StateProv",
    "IsCurrent",
    "BatchID",
    "EffectiveDate",
    "EndDate",
]


def load_dimcustomer(
    spark: SparkSession, settings, schema_path: str, insert_path: str
) -> None:
    """Load the DimCustomer dimension table into the Data Warehouse."""
    if settings.run.debugging:
        expected_row_count = (
            spark.table("stg_customermgmt")
            .filter("ActionType IN ('NEW', 'UPDCUST', 'INACT')")
            .count()
        )

    logger.info("Starting DimCustomer load")

    execute_sql_file(
        spark=spark, sql_path=Path(schema_path) / "create_dimcustomer.sql"
    )
    logger.info("DimCustomer table created successfully")

    execute_sql_file(
        spark=spark, sql_path=Path(insert_path) / "insert_dimcustomer.sql"
    )
    logger.info("DimCustomer data inserted successfully")

    # TODO (Spec 4.5.4.4): Insert into DImessages when Tier NOT IN (1, 2, 3) (including NULL):
    #   MessageSource = 'DimCustomer', MessageType = 'Alert',
    #   MessageText = 'Invalid customer tier',
    #   MessageData = CONCAT('C_ID = ', CustomerID, ', C_TIER = ', Tier)
    # TODO (Spec 4.5.4.5): Once BatchDate (BatchDate.txt) and DImessages are implemented,
    #   insert into DImessages when DOB < ADD_MONTHS(BatchDate, -1200) OR DOB > BatchDate:
    #   MessageSource = 'DimCustomer', MessageType = 'Alert',
    #   MessageText = 'DOB out of range',
    #   MessageData = CONCAT('C_ID = ', CustomerID, ', C_DOB = ', DOB)
    # TODO (Spec 4.5.4.3): Once DimAccount is implemented, ensure:
    #   - UPDCUST triggers a history-tracking update to all current accounts in DimAccount (clause 4.4.1.6)
    #   - INACT makes all current accounts for that customer inactive in DimAccount (clause 4.5.1.3)

    if settings.run.debugging:
        validate_table(
            spark=spark,
            table_name="DimCustomer",
            expected_columns=EXPECTED_COLUMNS,
            expected_row_count=expected_row_count,
            not_null_columns=NOT_NULL_COLUMNS,
        )
