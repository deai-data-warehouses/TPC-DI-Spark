import logging
from pathlib import Path

from pyspark.sql import SparkSession

from src.historical_load.utils import execute_sql_file, validate_table

logger = logging.getLogger(__name__)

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
    "EndDate",
]

NOT_NULL_COLUMNS = [
    "SK_AccountID",
    "AccountID",
    "SK_BrokerID",
    "SK_CustomerID",
    "Status",
    "TaxStatus",
    "IsCurrent",
    "BatchID",
    "EffectiveDate",
    "EndDate",
]


def _validate_dimaccount(spark: SparkSession) -> int:
    """Run schema, SCD Type 2, domain, and referential integrity checks on DimAccount."""
    actual_row_count = spark.table("DimAccount").count()
    if actual_row_count <= 0:
        raise ValueError("DimAccount table is empty after insert")

    validate_table(
        spark=spark,
        table_name="DimAccount",
        expected_columns=EXPECTED_COLUMNS,
        expected_row_count=actual_row_count,
        not_null_columns=NOT_NULL_COLUMNS,
    )

    expected_distinct_accounts = spark.sql(
        """
        SELECT COUNT(DISTINCT CAST(TRIM(acct.CA_ID) AS BIGINT)) AS cnt
        FROM stg_customermgmt
        LATERAL VIEW explode(Customer.Account) AS acct
        """
    ).first()["cnt"]

    metrics = spark.sql(
        """
        SELECT
            COUNT(DISTINCT AccountID) AS distinct_accounts,
            COUNT(*) - COUNT(DISTINCT SK_AccountID) AS duplicate_sk_count,
            SUM(CASE WHEN EffectiveDate >= EndDate THEN 1 ELSE 0 END) AS invalid_date_range_count,
            SUM(CASE WHEN BatchID <> 1 THEN 1 ELSE 0 END) AS non_batch1_count,
            SUM(CASE WHEN Status NOT IN ('Active', 'Inactive') THEN 1 ELSE 0 END) AS invalid_status_count,
            SUM(CASE WHEN TaxStatus NOT IN (0, 1, 2) THEN 1 ELSE 0 END) AS invalid_tax_status_count,
            SUM(CASE WHEN (EndDate = DATE('9999-12-31')) <> IsCurrent THEN 1 ELSE 0 END) AS iscurrent_mismatch_count
        FROM DimAccount
        """
    ).first()

    if metrics["distinct_accounts"] != expected_distinct_accounts:
        raise ValueError(
            f"DimAccount distinct AccountID count mismatch: "
            f"expected {expected_distinct_accounts}, got {metrics['distinct_accounts']}"
        )
    if metrics["duplicate_sk_count"] > 0:
        raise ValueError(
            f"DimAccount has {metrics['duplicate_sk_count']} duplicate SK_AccountID values"
        )
    if metrics["invalid_date_range_count"] > 0:
        raise ValueError(
            f"DimAccount has {metrics['invalid_date_range_count']} rows with EffectiveDate >= EndDate"
        )
    if metrics["non_batch1_count"] > 0:
        raise ValueError(
            f"DimAccount has {metrics['non_batch1_count']} rows with BatchID <> 1"
        )
    if metrics["invalid_status_count"] > 0:
        raise ValueError(
            f"DimAccount has {metrics['invalid_status_count']} rows with invalid Status"
        )
    if metrics["invalid_tax_status_count"] > 0:
        raise ValueError(
            f"DimAccount has {metrics['invalid_tax_status_count']} rows with invalid TaxStatus"
        )
    if metrics["iscurrent_mismatch_count"] > 0:
        raise ValueError(
            f"DimAccount has {metrics['iscurrent_mismatch_count']} rows where IsCurrent disagrees with EndDate"
        )

    scd2_issues = spark.sql(
        """
        SELECT
            (
                SELECT COUNT(*)
                FROM (
                    SELECT AccountID, EffectiveDate
                    FROM DimAccount
                    GROUP BY AccountID, EffectiveDate
                    HAVING COUNT(*) > 1
                )
            ) AS duplicate_acct_day,
            (
                SELECT COUNT(*)
                FROM (
                    SELECT AccountID
                    FROM DimAccount
                    GROUP BY AccountID
                    HAVING SUM(CASE WHEN IsCurrent THEN 1 ELSE 0 END) <> 1
                )
            ) AS bad_current_per_acct,
            (
                SELECT (SELECT COUNT(*) FROM DimAccount) - (
                    (SELECT COUNT(*) FROM DimAccount a JOIN DimAccount b ON a.AccountID = b.AccountID AND a.EndDate = b.EffectiveDate)
                    + (SELECT COUNT(*) FROM DimAccount WHERE EndDate = DATE('9999-12-31'))
                )
            ) AS unaligned_enddate_count,
            (
                SELECT COUNT(*)
                FROM DimAccount a
                JOIN DimAccount b
                    ON a.AccountID = b.AccountID
                   AND a.SK_AccountID <> b.SK_AccountID
                   AND a.EffectiveDate >= b.EffectiveDate
                   AND a.EffectiveDate < b.EndDate
            ) AS overlap_count
        """
    ).first()

    if scd2_issues["duplicate_acct_day"] > 0:
        raise ValueError(
            f"DimAccount has {scd2_issues['duplicate_acct_day']} duplicate (AccountID, EffectiveDate) pairs"
        )
    if scd2_issues["bad_current_per_acct"] > 0:
        raise ValueError(
            f"DimAccount has {scd2_issues['bad_current_per_acct']} accounts without exactly one IsCurrent=TRUE row"
        )
    if scd2_issues["unaligned_enddate_count"] != 0:
        raise ValueError(
            f"DimAccount EndDate alignment check failed (diff={scd2_issues['unaligned_enddate_count']})"
        )
    if scd2_issues["overlap_count"] > 0:
        raise ValueError(
            f"DimAccount has {scd2_issues['overlap_count']} overlapping SCD2 date ranges"
        )

    ref_issues = spark.sql(
        """
        SELECT
            (SELECT COUNT(*) FROM DimAccount) - (
                SELECT COUNT(*)
                FROM DimAccount da
                JOIN DimCustomer dc
                    ON da.SK_CustomerID = dc.SK_CustomerID
                   AND dc.EffectiveDate <= da.EffectiveDate
                   AND da.EndDate <= dc.EndDate
            ) AS bad_customer_fk_count,
            (SELECT COUNT(*) FROM DimAccount) - (
                SELECT COUNT(*)
                FROM DimAccount da
                JOIN DimBroker db
                    ON da.SK_BrokerID = db.SK_BrokerID
                   AND db.EffectiveDate <= da.EffectiveDate
                   AND da.EndDate <= db.EndDate
            ) AS bad_broker_fk_count,
            (
                SELECT COUNT(*)
                FROM DimAccount da
                JOIN DimCustomer dc
                    ON da.SK_CustomerID = dc.SK_CustomerID
                WHERE dc.Status = 'Inactive'
                  AND da.Status <> 'Inactive'
            ) AS active_acct_for_inactive_cust
        """
    ).first()

    if ref_issues["bad_customer_fk_count"] != 0:
        raise ValueError(
            f"DimAccount has {ref_issues['bad_customer_fk_count']} rows failing DimCustomer SCD2 FK containment"
        )
    if ref_issues["bad_broker_fk_count"] != 0:
        raise ValueError(
            f"DimAccount has {ref_issues['bad_broker_fk_count']} rows failing DimBroker SCD2 FK containment"
        )
    if ref_issues["active_acct_for_inactive_cust"] > 0:
        raise ValueError(
            f"DimAccount has {ref_issues['active_acct_for_inactive_cust']} non-Inactive rows linked to Inactive DimCustomer records"
        )

    return actual_row_count


def load_dimaccount(
    spark: SparkSession, settings, schema_path: str, insert_path: str
) -> None:
    """Load the DimAccount dimension table into the Data Warehouse."""
    logger.info("Starting DimAccount load")

    execute_sql_file(
        spark=spark, sql_path=Path(schema_path) / "create_dimaccount.sql"
    )
    logger.info("DimAccount table created successfully")

    execute_sql_file(
        spark=spark, sql_path=Path(insert_path) / "insert_dimaccount.sql"
    )
    logger.info("DimAccount data inserted successfully")

    if settings.run.debugging:
        actual_row_count = _validate_dimaccount(spark)
        logger.info(
            "DimAccount post-load checks passed: %d rows", actual_row_count
        )
