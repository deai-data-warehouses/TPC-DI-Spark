import logging
from pathlib import Path

from pyspark.sql import SparkSession

from src.historical_load.utils import (
    execute_sql_file,
    validate_scd2_dimension,
    validate_table,
)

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
        cust_stats = spark.sql(
            """
            SELECT
                COUNT(DISTINCT CAST(Customer.C_ID AS BIGINT)) AS distinct_customers,
                COUNT(
                    DISTINCT STRUCT(
                        CAST(Customer.C_ID AS BIGINT),
                        CAST(TO_TIMESTAMP(ActionTS) AS DATE)
                    )
                ) AS expected_customer_days
            FROM stg_customermgmt
            WHERE ActionType IN ('NEW', 'UPDCUST', 'INACT')
            """
        ).first()
        expected_row_count = cust_stats["expected_customer_days"]
        expected_distinct_customers = cust_stats["distinct_customers"]

    logger.info("Starting DimCustomer load")

    execute_sql_file(
        spark=spark, sql_path=Path(schema_path) / "create_dimcustomer.sql"
    )
    logger.info("DimCustomer table created successfully")

    execute_sql_file(
        spark=spark, sql_path=Path(insert_path) / "insert_dimcustomer.sql"
    )
    logger.info("DimCustomer data and DImessages alerts inserted successfully")

    if settings.run.debugging:
        validate_table(
            spark=spark,
            table_name="DimCustomer",
            expected_columns=EXPECTED_COLUMNS,
            expected_row_count=expected_row_count,
            not_null_columns=NOT_NULL_COLUMNS,
        )

        validate_scd2_dimension(
            spark=spark,
            table_name="DimCustomer",
            sk_column="SK_CustomerID",
            nk_column="CustomerID",
            expected_distinct_keys=expected_distinct_customers,
            expected_batch_id=1,
        )

        domain_issues = spark.sql(
            """
            SELECT
                SUM(CASE WHEN Status NOT IN ('Active', 'Inactive') THEN 1 ELSE 0 END) AS invalid_status_count,
                SUM(CASE WHEN Gender NOT IN ('M', 'F', 'U') THEN 1 ELSE 0 END) AS invalid_gender_count,
                (SELECT COUNT(*) FROM DimCustomer) - (
                    SELECT COUNT(*)
                    FROM DimCustomer c
                    JOIN TaxRate t
                        ON c.LocalTaxRateDesc = t.TX_NAME
                       AND c.LocalTaxRate = t.TX_RATE
                ) AS bad_local_tax_count,
                (SELECT COUNT(*) FROM DimCustomer) - (
                    SELECT COUNT(*)
                    FROM DimCustomer c
                    JOIN TaxRate t
                        ON c.NationalTaxRateDesc = t.TX_NAME
                       AND c.NationalTaxRate = t.TX_RATE
                ) AS bad_nat_tax_count
            FROM DimCustomer
            """
        ).first()

        if domain_issues["invalid_status_count"] > 0:
            raise ValueError(
                f"DimCustomer has {domain_issues['invalid_status_count']} rows with invalid Status"
            )
        if domain_issues["invalid_gender_count"] > 0:
            raise ValueError(
                f"DimCustomer has {domain_issues['invalid_gender_count']} rows with invalid Gender"
            )
        if domain_issues["bad_local_tax_count"] != 0:
            raise ValueError(
                f"DimCustomer has {domain_issues['bad_local_tax_count']} rows failing LocalTaxRate FK check"
            )
        if domain_issues["bad_nat_tax_count"] != 0:
            raise ValueError(
                f"DimCustomer has {domain_issues['bad_nat_tax_count']} rows failing NationalTaxRate FK check"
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
