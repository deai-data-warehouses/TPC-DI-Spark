import logging
from pathlib import Path

from pyspark.sql import SparkSession

from src.historical_load.loaders.load_factcashbalances import (
    EXPECTED_COLUMNS,
    NOT_NULL_COLUMNS,
)
from src.historical_load.utils import execute_sql_file, validate_table

logger = logging.getLogger(__name__)

REQUIRED_TABLES = [
    "stg_CashTransaction",
    "stg_batch_meta",
    "FactCashBalances",
    "DimAccount",
    "DimCustomer",
    "DimBroker",
    "DimDate",
]


def _snapshot_pre_update_metrics(spark: SparkSession) -> dict:
    """Capture pre-update FactCashBalances counts and expected batch Cash sum."""
    batch_meta = spark.sql(
        """
        SELECT
            bm.BatchID,
            d.SK_DateID AS batch_date_sk
        FROM stg_batch_meta bm
        JOIN DimDate d
            ON bm.BatchDate = d.DateValue
        LIMIT 1
        """
    ).first()
    if batch_meta is None:
        raise ValueError("Could not resolve stg_batch_meta.BatchDate in DimDate")

    prev_row_count = spark.table("FactCashBalances").count()

    expected = spark.sql(
        """
        WITH daily_cash AS (
            SELECT
                CAST(TRIM(CT_CA_ID) AS BIGINT) AS AccountID,
                CAST(SUM(CAST(TRIM(CT_AMT) AS DECIMAL(15,2))) AS DECIMAL(15,2)) AS daily_net_cash
            FROM stg_CashTransaction
            GROUP BY CAST(TRIM(CT_CA_ID) AS BIGINT)
        ),
        prior_cash AS (
            SELECT
                AccountID,
                Cash AS prior_balance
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
        SELECT
            COUNT(*) AS expected_new_rows,
            CAST(
                SUM(COALESCE(pc.prior_balance, CAST(0 AS DECIMAL(15,2))) + dc.daily_net_cash)
                AS DECIMAL(20,2)
            ) AS expected_batch_cash_sum
        FROM daily_cash dc
        LEFT JOIN prior_cash pc
            ON dc.AccountID = pc.AccountID
        """
    ).first()

    return {
        "batch_id": int(batch_meta["BatchID"]),
        "batch_date_sk": int(batch_meta["batch_date_sk"]),
        "prev_row_count": prev_row_count,
        "expected_new_rows": int(expected["expected_new_rows"] or 0),
        "expected_batch_cash_sum": expected["expected_batch_cash_sum"],
    }


def _validate_post_update(spark: SparkSession, pre: dict) -> None:
    """Validate FactCashBalances schema, uniqueness, Cash conservation, and SCD2 FKs."""
    batch_id = pre["batch_id"]
    batch_date_sk = pre["batch_date_sk"]
    expected_row_count = pre["prev_row_count"] + pre["expected_new_rows"]

    validate_table(
        spark=spark,
        table_name="FactCashBalances",
        expected_columns=EXPECTED_COLUMNS,
        expected_row_count=expected_row_count,
        not_null_columns=NOT_NULL_COLUMNS,
    )

    metrics = spark.sql(
        f"""
        SELECT
            COUNT(*) AS total_rows,
            (SELECT COUNT(*) FROM (SELECT DISTINCT SK_AccountID, SK_DateID FROM FactCashBalances)) AS distinct_acct_days,
            SUM(CASE WHEN BatchID = {batch_id} THEN 1 ELSE 0 END) AS batch_rows,
            SUM(CASE WHEN BatchID = {batch_id} AND SK_DateID <> {batch_date_sk} THEN 1 ELSE 0 END) AS bad_date_rows,
            CAST(SUM(CASE WHEN BatchID = {batch_id} THEN Cash ELSE CAST(0 AS DECIMAL(15,2)) END) AS DECIMAL(20,2)) AS actual_batch_cash_sum
        FROM FactCashBalances
        """
    ).first()

    if metrics["distinct_acct_days"] != expected_row_count:
        raise ValueError(
            f"FactCashBalances uniqueness check failed: "
            f"expected {expected_row_count} distinct (SK_AccountID, SK_DateID), "
            f"got {metrics['distinct_acct_days']}"
        )
    if metrics["batch_rows"] != pre["expected_new_rows"]:
        raise ValueError(
            f"FactCashBalances Batch {batch_id} row count mismatch: "
            f"expected {pre['expected_new_rows']}, got {metrics['batch_rows']}"
        )
    if (metrics["bad_date_rows"] or 0) > 0:
        raise ValueError(
            f"FactCashBalances has {metrics['bad_date_rows']} Batch {batch_id} rows with SK_DateID <> {batch_date_sk}"
        )
    if pre["expected_new_rows"] > 0 and metrics["actual_batch_cash_sum"] != pre["expected_batch_cash_sum"]:
        raise ValueError(
            f"FactCashBalances Batch {batch_id} cash sum mismatch: "
            f"expected {pre['expected_batch_cash_sum']}, got {metrics['actual_batch_cash_sum']}"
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
           AND dd.DateValue <= da.EndDate
        JOIN DimCustomer dcu
            ON fcb.SK_CustomerID = dcu.SK_CustomerID
           AND dcu.EffectiveDate <= dd.DateValue
           AND dd.DateValue <= dcu.EndDate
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
        "FactCashBalances Batch %d update validated: +%d account-day rows, total=%d rows",
        batch_id,
        pre["expected_new_rows"],
        expected_row_count,
    )


def load_factcashbalances(
    spark: SparkSession, settings, sql_path: str | Path
) -> None:
    """Insert daily net cash balance snapshots for the current incremental batch."""
    for table_name in REQUIRED_TABLES:
        if not spark.catalog.tableExists(table_name):
            raise ValueError(f"Required table or view does not exist: {table_name}")

    pre = _snapshot_pre_update_metrics(spark) if settings.run.debugging else None

    logger.info("Updating FactCashBalances (incremental)")
    execute_sql_file(
        spark=spark,
        sql_path=Path(sql_path) / "insert_factcashbalances.sql",
    )

    if settings.run.debugging and pre is not None:
        _validate_post_update(spark, pre)
