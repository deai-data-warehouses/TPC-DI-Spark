import logging
from pathlib import Path

from pyspark.sql import SparkSession

from src.historical_load.utils import execute_sql_file, validate_table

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
    logger.info("DimCustomer data and DImessages alerts inserted successfully")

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

        # Verify Spec 4.5.4.4 (Invalid customer tier) and Spec 4.5.4.5 (DOB out of range) alert counts.
        expected_tier_alerts = (
            spark.table("stg_customermgmt")
            .filter(
                "ActionType = 'NEW' AND (Customer.C_TIER IS NULL OR TRIM(Customer.C_TIER) NOT IN ('1', '2', '3'))"
            )
            .count()
        )
        actual_tier_alerts = (
            spark.table("DImessages")
            .filter(
                "BatchID = 1 AND MessageSource = 'DimCustomer' "
                "AND MessageType = 'Alert' AND MessageText = 'Invalid customer tier'"
            )
            .count()
        )
        if actual_tier_alerts != expected_tier_alerts:
            raise ValueError(
                f"DImessages invalid tier alert count mismatch for DimCustomer: "
                f"expected {expected_tier_alerts}, got {actual_tier_alerts}"
            )

        expected_dob_alerts = spark.sql(
            """
            SELECT COUNT(*) AS cnt
            FROM stg_customermgmt
            CROSS JOIN (
                SELECT CAST(TRIM(BatchDate) AS DATE) AS BatchDate
                FROM stg_BatchDate
                LIMIT 1
            ) bd
            WHERE ActionType = 'NEW'
              AND (
                  CAST(TRIM(Customer.C_DOB) AS DATE) < ADD_MONTHS(bd.BatchDate, -1200)
                  OR CAST(TRIM(Customer.C_DOB) AS DATE) > bd.BatchDate
              )
            """
        ).first()["cnt"]
        actual_dob_alerts = (
            spark.table("DImessages")
            .filter(
                "BatchID = 1 AND MessageSource = 'DimCustomer' "
                "AND MessageType = 'Alert' AND MessageText = 'DOB out of range'"
            )
            .count()
        )
        if actual_dob_alerts != expected_dob_alerts:
            raise ValueError(
                f"DImessages DOB alert count mismatch for DimCustomer: "
                f"expected {expected_dob_alerts}, got {actual_dob_alerts}"
            )

        logger.info(
            "DimCustomer alerts logged to DImessages: %d tier alerts, %d DOB alerts",
            actual_tier_alerts,
            actual_dob_alerts,
        )
