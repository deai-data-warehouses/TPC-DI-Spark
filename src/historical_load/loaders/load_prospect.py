import logging
from pathlib import Path

from pyspark.sql import SparkSession

from src.historical_load.utils import execute_sql_file, validate_table

logger = logging.getLogger(__name__)

EXPECTED_COLUMNS = [
    "AgencyID",
    "SK_RecordDateID",
    "SK_UpdateDateID",
    "BatchID",
    "IsCustomer",
    "LastName",
    "FirstName",
    "MiddleInitial",
    "Gender",
    "AddressLine1",
    "AddressLine2",
    "PostalCode",
    "City",
    "State",
    "Country",
    "Phone",
    "Income",
    "NumberCars",
    "NumberChildren",
    "MaritalStatus",
    "Age",
    "CreditRating",
    "OwnOrRentFlag",
    "Employer",
    "NumberCreditCards",
    "NetWorth",
    "MarketingNameplate",
]

NOT_NULL_COLUMNS = [
    "AgencyID",
    "SK_RecordDateID",
    "SK_UpdateDateID",
    "BatchID",
    "IsCustomer",
    "LastName",
    "FirstName",
    "City",
    "State",
]


def load_prospect(
    spark: SparkSession, settings, schema_path: str, insert_path: str
) -> None:
    """Load the Prospect table into the Data Warehouse."""
    if settings.run.debugging:
        expected_row_count = spark.table("stg_Prospect").count()

    logger.info("Starting Prospect load")

    execute_sql_file(
        spark=spark, sql_path=Path(schema_path) / "create_prospect.sql"
    )
    logger.info("Prospect table created successfully")

    execute_sql_file(
        spark=spark, sql_path=Path(insert_path) / "insert_prospect.sql"
    )
    logger.info("Prospect data and DImessages status inserted successfully")

    if settings.run.debugging:
        validate_table(
            spark=spark,
            table_name="Prospect",
            expected_columns=EXPECTED_COLUMNS,
            expected_row_count=expected_row_count,
            not_null_columns=NOT_NULL_COLUMNS,
        )

        # Verify Spec 4.5.15.2 status message in DImessages matches inserted row count.
        status_rows = (
            spark.table("DImessages")
            .filter(
                "BatchID = 1 AND MessageSource = 'Prospect' "
                "AND MessageType = 'Status' AND MessageText = 'Inserted rows'"
            )
            .collect()
        )
        if len(status_rows) != 1 or status_rows[0]["MessageData"] != str(expected_row_count):
            raise ValueError(
                f"DImessages status mismatch for Prospect: expected 1 row with "
                f"MessageData='{expected_row_count}', got {status_rows}"
            )

        issues = spark.sql(
            """
            SELECT
                SUM(CASE WHEN BatchID <> 1 THEN 1 ELSE 0 END) AS non_batch1_count,
                SUM(CASE WHEN SK_RecordDateID < SK_UpdateDateID THEN 1 ELSE 0 END) AS inverted_date_count,
                (SELECT COUNT(*) FROM Prospect) - (
                    SELECT COUNT(*)
                    FROM Prospect p
                    JOIN DimDate dr
                        ON p.SK_RecordDateID = dr.SK_DateID
                    JOIN DimDate du
                        ON p.SK_UpdateDateID = du.SK_DateID
                ) AS bad_date_fk_count
            FROM Prospect
            """
        ).first()

        if issues["non_batch1_count"] > 0:
            raise ValueError(
                f"Prospect has {issues['non_batch1_count']} rows with BatchID <> 1"
            )
        if issues["inverted_date_count"] > 0:
            raise ValueError(
                f"Prospect has {issues['inverted_date_count']} rows with SK_RecordDateID < SK_UpdateDateID"
            )
        if issues["bad_date_fk_count"] != 0:
            raise ValueError(
                f"Prospect has {issues['bad_date_fk_count']} rows failing DimDate FK"
            )
