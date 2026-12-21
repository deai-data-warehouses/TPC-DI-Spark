import logging
from pathlib import Path

from pyspark.sql import SparkSession

from src.historical_load.loaders.load_factmarkethistory import (
    EXPECTED_COLUMNS,
    NOT_NULL_COLUMNS,
)
from src.historical_load.utils import execute_sql_file, validate_table

logger = logging.getLogger(__name__)

REQUIRED_TABLES = [
    "stg_DailyMarket",
    "stg_batch_meta",
    "FactMarketHistory",
    "DimSecurity",
    "DimCompany",
    "DimDate",
    "Financial",
    "DImessages",
]


def _snapshot_pre_update_metrics(spark: SparkSession) -> dict:
    """Capture pre-update FactMarketHistory and staging counts for post-load assertions."""
    batch_meta = spark.sql("SELECT BatchID, BatchDate FROM stg_batch_meta LIMIT 1").first()
    if batch_meta is None or batch_meta["BatchDate"] is None:
        raise ValueError(f"Invalid stg_batch_meta row: {batch_meta}")

    dm_stats = spark.sql(
        """
        SELECT
            COUNT(*) AS expected_new_rows,
            SUM(CASE WHEN TRIM(CDC_FLAG) <> 'I' THEN 1 ELSE 0 END) AS non_insert_count
        FROM stg_DailyMarket
        """
    ).first()

    non_insert_count = int(dm_stats["non_insert_count"] or 0)
    if non_insert_count > 0:
        raise ValueError(
            f"stg_DailyMarket has {non_insert_count} rows with unexpected CDC_FLAG <> 'I'"
        )

    return {
        "batch_id": int(batch_meta["BatchID"]),
        "batch_date": batch_meta["BatchDate"],
        "prev_row_count": spark.table("FactMarketHistory").count(),
        "expected_new_rows": int(dm_stats["expected_new_rows"] or 0),
    }


def _validate_post_update(spark: SparkSession, pre: dict) -> None:
    """Validate FactMarketHistory schema, price invariants, alerts, batch dates, and FKs."""
    batch_id = pre["batch_id"]
    batch_date = pre["batch_date"]
    expected_row_count = pre["prev_row_count"] + pre["expected_new_rows"]

    validate_table(
        spark=spark,
        table_name="FactMarketHistory",
        expected_columns=EXPECTED_COLUMNS,
        expected_row_count=expected_row_count,
        not_null_columns=NOT_NULL_COLUMNS,
    )

    metrics = spark.sql(
        f"""
        SELECT
            SUM(CASE WHEN fmh.BatchID = {batch_id} THEN 1 ELSE 0 END) AS batch_rows,
            SUM(
                CASE
                    WHEN fmh.BatchID = {batch_id} AND fmh.PERatio IS NULL
                    THEN 1 ELSE 0
                END
            ) AS batch_null_pe_count,
            SUM(
                CASE
                    WHEN fmh.BatchID = {batch_id}
                     AND (
                         dd.DateValue < DATE_SUB(DATE('{batch_date}'), 1)
                         OR dd.DateValue >= DATE('{batch_date}')
                     )
                    THEN 1 ELSE 0
                END
            ) AS bad_batch_date_rows,
            SUM(
                CASE
                    WHEN NOT (
                        fmh.FiftyTwoWeekLow <= fmh.DayLow
                        AND fmh.DayLow <= fmh.ClosePrice
                        AND fmh.ClosePrice <= fmh.DayHigh
                        AND fmh.DayHigh <= fmh.FiftyTwoWeekHigh
                    )
                    THEN 1 ELSE 0
                END
            ) AS boundary_violations
        FROM FactMarketHistory fmh
        JOIN DimDate dd
            ON fmh.SK_DateID = dd.SK_DateID
        """
    ).first()

    if (metrics["batch_rows"] or 0) != pre["expected_new_rows"]:
        raise ValueError(
            f"FactMarketHistory Batch {batch_id} row count mismatch: "
            f"expected {pre['expected_new_rows']}, got {metrics['batch_rows']}"
        )
    if (metrics["bad_batch_date_rows"] or 0) > 0:
        raise ValueError(
            f"FactMarketHistory has {metrics['bad_batch_date_rows']} Batch {batch_id} rows "
            f"outside [{batch_date} - 1, {batch_date})"
        )
    if (metrics["boundary_violations"] or 0) > 0:
        raise ValueError(
            f"FactMarketHistory price boundary invariant violated in {metrics['boundary_violations']} rows"
        )

    expected_alert_count = spark.sql(
        f"""
        WITH company_qtrs_with_earnings AS (
            SELECT DISTINCT
                dc.CompanyID,
                ADD_MONTHS(f.FI_QTR_START_DATE, offset_months) AS TargetQtrStartDate
            FROM Financial f
            JOIN DimCompany dc
                ON f.SK_CompanyID = dc.SK_CompanyID
            LATERAL VIEW EXPLODE(ARRAY(3, 6, 9, 12)) t AS offset_months
            WHERE f.FI_BASIC_EPS IS NOT NULL
        )
        SELECT COUNT(*) AS cnt
        FROM FactMarketHistory fmh
        JOIN DimSecurity ds
            ON fmh.SK_SecurityID = ds.SK_SecurityID
        JOIN DimCompany dc
            ON ds.SK_CompanyID = dc.SK_CompanyID
        JOIN DimDate dd
            ON fmh.SK_DateID = dd.SK_DateID
        LEFT ANTI JOIN company_qtrs_with_earnings eq
            ON dc.CompanyID = eq.CompanyID
           AND TRUNC(dd.DateValue, 'QUARTER') = eq.TargetQtrStartDate
        WHERE fmh.BatchID = {batch_id}
        """
    ).first()["cnt"]

    alert_count = (
        spark.table("DImessages")
        .filter(
            f"BatchID = {batch_id} "
            "AND MessageSource = 'FactMarketHistory' "
            "AND MessageType = 'Alert' "
            "AND MessageText = 'No earnings for company'"
        )
        .count()
    )
    if alert_count != expected_alert_count:
        raise ValueError(
            f"DImessages alert count mismatch for FactMarketHistory Batch {batch_id}: "
            f"expected {expected_alert_count}, got {alert_count}"
        )
    batch_null_pe_count = int(metrics["batch_null_pe_count"] or 0)
    if batch_null_pe_count < alert_count:
        raise ValueError(
            f"FactMarketHistory Batch {batch_id} has fewer NULL PERatio rows ({batch_null_pe_count}) "
            f"than missing-earnings alerts ({alert_count})"
        )

    joined_count = spark.sql(
        """
        SELECT COUNT(*) AS joined_count
        FROM FactMarketHistory fmh
        JOIN DimDate dd
            ON fmh.SK_DateID = dd.SK_DateID
        JOIN DimSecurity ds
            ON fmh.SK_SecurityID = ds.SK_SecurityID
           AND ds.EffectiveDate <= dd.DateValue
           AND dd.DateValue <= ds.EndDate
        JOIN DimCompany dc
            ON fmh.SK_CompanyID = dc.SK_CompanyID
           AND dc.EffectiveDate <= dd.DateValue
           AND dd.DateValue <= dc.EndDate
        """
    ).first()["joined_count"]

    if joined_count != expected_row_count:
        raise ValueError(
            f"FactMarketHistory referential/SCD2 join count mismatch: "
            f"expected {expected_row_count}, got {joined_count}"
        )

    logger.info(
        "FactMarketHistory Batch %d update validated: +%d rows, alerts=%d, total=%d rows",
        batch_id,
        pre["expected_new_rows"],
        alert_count,
        expected_row_count,
    )


def load_factmarkethistory(
    spark: SparkSession, settings, sql_path: str | Path
) -> None:
    """Insert daily market records and missing-earnings alerts for the current batch."""
    for table_name in REQUIRED_TABLES:
        if not spark.catalog.tableExists(table_name):
            raise ValueError(f"Required table or view does not exist: {table_name}")

    pre = _snapshot_pre_update_metrics(spark) if settings.run.debugging else None

    logger.info("Updating FactMarketHistory (incremental)")
    execute_sql_file(
        spark=spark,
        sql_path=Path(sql_path) / "insert_factmarkethistory.sql",
    )

    if settings.run.debugging and pre is not None:
        _validate_post_update(spark, pre)
