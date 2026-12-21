import logging
from pathlib import Path

from pyspark.sql import SparkSession

from src.historical_load.loaders.load_factholdings import (
    EXPECTED_COLUMNS,
    NOT_NULL_COLUMNS,
)
from src.historical_load.utils import execute_sql_file, validate_table

logger = logging.getLogger(__name__)

REQUIRED_TABLES = [
    "stg_HoldingHistory",
    "stg_batch_meta",
    "FactHoldings",
    "DimTrade",
    "DimDate",
    "DimTime",
    "DimCustomer",
    "DimAccount",
    "DimBroker",
    "DimSecurity",
    "DimCompany",
]


def _snapshot_pre_update_metrics(spark: SparkSession) -> dict:
    """Capture pre-update FactHoldings and staging counts for post-load assertions."""
    batch_meta = spark.sql("SELECT BatchID, BatchDate FROM stg_batch_meta LIMIT 1").first()
    if batch_meta is None or batch_meta["BatchDate"] is None:
        raise ValueError(f"Invalid stg_batch_meta row: {batch_meta}")

    return {
        "batch_id": int(batch_meta["BatchID"]),
        "batch_date": batch_meta["BatchDate"],
        "prev_row_count": spark.table("FactHoldings").count(),
        "expected_new_rows": spark.table("stg_HoldingHistory").count(),
    }


def _validate_post_update(spark: SparkSession, pre: dict) -> None:
    """Validate FactHoldings schema, price positivity, batch dates, and SCD2 FKs."""
    batch_id = pre["batch_id"]
    batch_date = pre["batch_date"]
    expected_row_count = pre["prev_row_count"] + pre["expected_new_rows"]

    validate_table(
        spark=spark,
        table_name="FactHoldings",
        expected_columns=EXPECTED_COLUMNS,
        expected_row_count=expected_row_count,
        not_null_columns=NOT_NULL_COLUMNS,
    )

    issues = spark.sql(
        f"""
        SELECT
            SUM(CASE WHEN fh.CurrentPrice IS NOT NULL AND fh.CurrentPrice <= 0 THEN 1 ELSE 0 END) AS non_positive_price_count,
            SUM(CASE WHEN fh.BatchID = {batch_id} THEN 1 ELSE 0 END) AS batch_rows,
            SUM(
                CASE
                    WHEN fh.BatchID = {batch_id} AND dd.DateValue <> DATE('{batch_date}')
                    THEN 1 ELSE 0
                END
            ) AS bad_batch_date_rows
        FROM FactHoldings fh
        LEFT JOIN DimDate dd
            ON fh.SK_DateID = dd.SK_DateID
        """
    ).first()

    if (issues["non_positive_price_count"] or 0) > 0:
        raise ValueError(
            f"FactHoldings has {issues['non_positive_price_count']} rows with CurrentPrice <= 0"
        )
    if (issues["batch_rows"] or 0) != pre["expected_new_rows"]:
        raise ValueError(
            f"FactHoldings Batch {batch_id} row count mismatch: "
            f"expected {pre['expected_new_rows']}, got {issues['batch_rows']}"
        )
    if (issues["bad_batch_date_rows"] or 0) > 0:
        raise ValueError(
            f"FactHoldings has {issues['bad_batch_date_rows']} Batch {batch_id} rows with DateValue <> {batch_date}"
        )

    joined_count = spark.sql(
        """
        SELECT COUNT(*) AS joined_count
        FROM FactHoldings fh
        JOIN DimTrade dt
            ON fh.CurrentTradeID = dt.TradeID
           AND fh.SK_DateID = dt.SK_CloseDateID
           AND fh.SK_TimeID = dt.SK_CloseTimeID
        JOIN DimDate dd
            ON fh.SK_DateID = dd.SK_DateID
        JOIN DimTime dt_time
            ON fh.SK_TimeID = dt_time.SK_TimeID
        JOIN DimCustomer dcu
            ON fh.SK_CustomerID = dcu.SK_CustomerID
           AND dcu.EffectiveDate <= dd.DateValue
        JOIN DimAccount da
            ON fh.SK_AccountID = da.SK_AccountID
           AND da.EffectiveDate <= dd.DateValue
        JOIN DimBroker db
            ON da.SK_BrokerID = db.SK_BrokerID
        JOIN DimSecurity ds
            ON fh.SK_SecurityID = ds.SK_SecurityID
           AND ds.EffectiveDate <= dd.DateValue
        JOIN DimCompany dc
            ON fh.SK_CompanyID = dc.SK_CompanyID
           AND dc.EffectiveDate <= dd.DateValue
        """
    ).first()["joined_count"]

    if joined_count != expected_row_count:
        raise ValueError(
            f"FactHoldings referential/audit join count mismatch: "
            f"expected {expected_row_count}, got {joined_count}"
        )

    logger.info(
        "FactHoldings Batch %d update validated: +%d holdings rows, total=%d rows",
        batch_id,
        pre["expected_new_rows"],
        expected_row_count,
    )


def load_factholdings(
    spark: SparkSession, settings, sql_path: str | Path
) -> None:
    """Insert new holding snapshots for the current incremental batch."""
    for table_name in REQUIRED_TABLES:
        if not spark.catalog.tableExists(table_name):
            raise ValueError(f"Required table or view does not exist: {table_name}")

    pre = _snapshot_pre_update_metrics(spark) if settings.run.debugging else None

    logger.info("Updating FactHoldings (incremental)")
    execute_sql_file(
        spark=spark,
        sql_path=Path(sql_path) / "insert_factholdings.sql",
    )

    if settings.run.debugging and pre is not None:
        _validate_post_update(spark, pre)
