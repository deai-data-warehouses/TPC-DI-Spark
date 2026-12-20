import logging
from pathlib import Path

from pyspark.sql import SparkSession

from src.historical_load.utils import execute_sql_file, validate_table

logger = logging.getLogger(__name__)

EXPECTED_COLUMNS = [
    "SK_CustomerID",
    "SK_AccountID",
    "SK_DateID",
    "Cash",
    "BatchID",
]

NOT_NULL_COLUMNS = [
    "SK_CustomerID",
    "SK_AccountID",
    "SK_DateID",
    "Cash",
    "BatchID",
]


def load_factcashbalances(
    spark: SparkSession, settings, schema_path: str, insert_path: str
) -> None:
    """Load the FactCashBalances fact table from CashTransaction staging data."""
    if settings.run.debugging:
        expected_row_count = spark.sql(
            """
            SELECT COUNT(*) AS cnt
            FROM (
                SELECT DISTINCT
                    CAST(TRIM(CT_CA_ID) AS BIGINT) AS AccountID,
                    CAST(CAST(TRIM(CT_DTS) AS TIMESTAMP_NTZ) AS DATE) AS tx_date
                FROM stg_CashTransaction
            )
            """
        ).first()["cnt"]

    logger.info("Starting FactCashBalances load")

    execute_sql_file(
        spark=spark, sql_path=Path(schema_path) / "create_factcashbalances.sql"
    )
    logger.info("FactCashBalances table created successfully")

    execute_sql_file(
        spark=spark, sql_path=Path(insert_path) / "insert_factcashbalances.sql"
    )
    logger.info("FactCashBalances data inserted successfully")

    if settings.run.debugging:
        validate_table(
            spark=spark,
            table_name="FactCashBalances",
            expected_columns=EXPECTED_COLUMNS,
            expected_row_count=expected_row_count,
            not_null_columns=NOT_NULL_COLUMNS,
        )

        fcb_df = spark.table("FactCashBalances")

        non_batch1_count = fcb_df.filter("BatchID <> 1").count()
        if non_batch1_count > 0:
            raise ValueError(
                f"FactCashBalances has {non_batch1_count} rows with BatchID <> 1"
            )

        distinct_acct_days = (
            fcb_df.select("SK_AccountID", "SK_DateID").distinct().count()
        )
        if distinct_acct_days != expected_row_count:
            raise ValueError(
                f"FactCashBalances uniqueness check failed: "
                f"expected {expected_row_count} distinct (SK_AccountID, SK_DateID), "
                f"got {distinct_acct_days}"
            )

        cash_mismatch_count = spark.sql(
            """
            WITH expected_totals AS (
                SELECT
                    CAST(TRIM(CT_CA_ID) AS BIGINT) AS AccountID,
                    CAST(SUM(CAST(TRIM(CT_AMT) AS DECIMAL(15,2))) AS DECIMAL(15,2)) AS expected_cash
                FROM stg_CashTransaction
                GROUP BY CAST(TRIM(CT_CA_ID) AS BIGINT)
            ),
            actual_latest AS (
                SELECT
                    AccountID,
                    Cash AS actual_cash
                FROM (
                    SELECT
                        da.AccountID,
                        fcb.Cash,
                        ROW_NUMBER() OVER (
                            PARTITION BY da.AccountID
                            ORDER BY fcb.SK_DateID DESC
                        ) AS rn
                    FROM FactCashBalances fcb
                    JOIN DimAccount da
                        ON fcb.SK_AccountID = da.SK_AccountID
                )
                WHERE rn = 1
            )
            SELECT COUNT(*) AS cnt
            FROM expected_totals e
            FULL OUTER JOIN actual_latest a
                ON e.AccountID = a.AccountID
            WHERE e.AccountID IS NULL
               OR a.AccountID IS NULL
               OR NOT (e.expected_cash <=> a.actual_cash)
            """
        ).first()["cnt"]
        if cash_mismatch_count > 0:
            raise ValueError(
                f"FactCashBalances cumulative cash conservation failed for "
                f"{cash_mismatch_count} accounts"
            )

        joined_count = spark.sql(
            """
            SELECT COUNT(*) AS joined_count
            FROM FactCashBalances fcb
            JOIN DimDate dd
                ON fcb.SK_DateID = dd.SK_DateID
            JOIN DimAccount da
                ON fcb.SK_AccountID = da.SK_AccountID
               AND da.EffectiveDate <= dd.DateValue
               AND dd.DateValue < da.EndDate
            JOIN DimCustomer dcu
                ON fcb.SK_CustomerID = dcu.SK_CustomerID
               AND dcu.EffectiveDate <= dd.DateValue
               AND dd.DateValue < dcu.EndDate
            JOIN DimBroker db
                ON da.SK_BrokerID = db.SK_BrokerID
            """
        ).first()["joined_count"]
        if joined_count != expected_row_count:
            raise ValueError(
                f"FactCashBalances referential/SCD2 join count mismatch: "
                f"expected {expected_row_count}, got {joined_count}"
            )

        logger.info(
            "FactCashBalances post-load checks passed: %d account-day rows",
            expected_row_count,
        )
