import logging
from pathlib import Path

from pyspark.sql import SparkSession

from src.historical_load.loaders.load_factwatches import (
    EXPECTED_COLUMNS,
    NOT_NULL_COLUMNS,
)
from src.historical_load.utils import execute_sql_file, validate_table

logger = logging.getLogger(__name__)

REQUIRED_TABLES = [
    "stg_WatchHistory",
    "stg_batch_meta",
    "FactWatches",
    "DimCustomer",
    "DimSecurity",
    "DimDate",
]


def _snapshot_pre_update_metrics(spark: SparkSession) -> dict:
    """Capture pre-update FactWatches and staging counts for post-load assertions."""
    batch_meta = spark.sql("SELECT BatchID, BatchDate FROM stg_batch_meta LIMIT 1").first()
    if batch_meta is None or batch_meta["BatchDate"] is None:
        raise ValueError(f"Invalid stg_batch_meta row: {batch_meta}")

    fw_stats = spark.sql(
        """
        SELECT
            COUNT(*) AS prev_row_count,
            SUM(CASE WHEN SK_DateID_DateRemoved IS NOT NULL THEN 1 ELSE 0 END) AS prev_removed_count
        FROM FactWatches
        """
    ).first()

    wh_stats = spark.sql(
        """
        SELECT
            SUM(CASE WHEN TRIM(W_ACTION) = 'ACTV' THEN 1 ELSE 0 END) AS expected_actv_count,
            SUM(CASE WHEN TRIM(W_ACTION) = 'CNCL' THEN 1 ELSE 0 END) AS expected_cncl_count
        FROM stg_WatchHistory
        """
    ).first()

    return {
        "batch_id": int(batch_meta["BatchID"]),
        "batch_date": batch_meta["BatchDate"],
        "prev_row_count": fw_stats["prev_row_count"],
        "prev_removed_count": int(fw_stats["prev_removed_count"] or 0),
        "expected_actv_count": int(wh_stats["expected_actv_count"] or 0),
        "expected_cncl_count": int(wh_stats["expected_cncl_count"] or 0),
    }


def _validate_post_update(spark: SparkSession, pre: dict) -> None:
    """Validate FactWatches schema, watch counts, date order/windows, and SCD2 FKs."""
    batch_id = pre["batch_id"]
    batch_date = pre["batch_date"]
    expected_row_count = pre["prev_row_count"] + pre["expected_actv_count"]
    expected_removed_count = pre["prev_removed_count"] + pre["expected_cncl_count"]

    validate_table(
        spark=spark,
        table_name="FactWatches",
        expected_columns=EXPECTED_COLUMNS,
        expected_row_count=expected_row_count,
        not_null_columns=NOT_NULL_COLUMNS,
    )

    metrics = spark.sql(
        f"""
        SELECT
            SUM(CASE WHEN fw.SK_DateID_DateRemoved IS NOT NULL THEN 1 ELSE 0 END) AS removed_count,
            SUM(
                CASE
                    WHEN fw.SK_DateID_DateRemoved IS NOT NULL
                     AND fw.SK_DateID_DatePlaced > fw.SK_DateID_DateRemoved
                    THEN 1 ELSE 0
                END
            ) AS inverted_date_count,
            SUM(
                CASE
                    WHEN fw.BatchID = {batch_id}
                     AND (
                         (fw.SK_DateID_DateRemoved IS NULL AND dp.DateValue <> DATE('{batch_date}'))
                         OR (fw.SK_DateID_DateRemoved IS NOT NULL AND dr.DateValue <> DATE('{batch_date}'))
                     )
                    THEN 1 ELSE 0
                END
            ) AS bad_batch_date_count
        FROM FactWatches fw
        JOIN DimDate dp
            ON fw.SK_DateID_DatePlaced = dp.SK_DateID
        LEFT JOIN DimDate dr
            ON fw.SK_DateID_DateRemoved = dr.SK_DateID
        """
    ).first()

    if (metrics["removed_count"] or 0) != expected_removed_count:
        raise ValueError(
            f"FactWatches removed watch count mismatch: "
            f"expected {expected_removed_count}, got {metrics['removed_count']}"
        )
    if (metrics["inverted_date_count"] or 0) > 0:
        raise ValueError(
            f"FactWatches has {metrics['inverted_date_count']} rows where "
            f"SK_DateID_DatePlaced > SK_DateID_DateRemoved"
        )
    if (metrics["bad_batch_date_count"] or 0) > 0:
        raise ValueError(
            f"FactWatches has {metrics['bad_batch_date_count']} Batch {batch_id} rows outside {batch_date}"
        )

    ref_check = spark.sql(
        """
        SELECT
            COUNT(*) AS joined_count,
            SUM(
                CASE
                    WHEN fw.SK_DateID_DateRemoved IS NOT NULL AND dr.SK_DateID IS NULL
                    THEN 1 ELSE 0
                END
            ) AS missing_removed_dates
        FROM FactWatches fw
        JOIN DimDate dp
            ON fw.SK_DateID_DatePlaced = dp.SK_DateID
        JOIN DimCustomer dc
            ON fw.SK_CustomerID = dc.SK_CustomerID
           AND dc.EffectiveDate <= dp.DateValue
           AND dp.DateValue <= dc.EndDate
        JOIN DimSecurity ds
            ON fw.SK_SecurityID = ds.SK_SecurityID
           AND ds.EffectiveDate <= dp.DateValue
           AND dp.DateValue <= ds.EndDate
        LEFT JOIN DimDate dr
            ON fw.SK_DateID_DateRemoved = dr.SK_DateID
        """
    ).first()

    if ref_check["joined_count"] != expected_row_count:
        raise ValueError(
            f"FactWatches referential/SCD2 join count mismatch: "
            f"expected {expected_row_count}, got {ref_check['joined_count']}"
        )
    if (ref_check["missing_removed_dates"] or 0) > 0:
        raise ValueError(
            f"FactWatches has {ref_check['missing_removed_dates']} rows "
            f"with SK_DateID_DateRemoved missing from DimDate"
        )

    logger.info(
        "FactWatches Batch %d update validated: +%d placed, %d removed, total=%d rows (total removed=%d)",
        batch_id,
        pre["expected_actv_count"],
        pre["expected_cncl_count"],
        expected_row_count,
        expected_removed_count,
    )


def load_factwatches(
    spark: SparkSession, settings, sql_path: str | Path
) -> None:
    """Close canceled watches and insert new watch placements for the current batch."""
    for table_name in REQUIRED_TABLES:
        if not spark.catalog.tableExists(table_name):
            raise ValueError(f"Required table or view does not exist: {table_name}")

    pre = _snapshot_pre_update_metrics(spark) if settings.run.debugging else None

    logger.info("Updating FactWatches (incremental)")
    execute_sql_file(
        spark=spark,
        sql_path=Path(sql_path) / "update_factwatches.sql",
    )

    if settings.run.debugging and pre is not None:
        _validate_post_update(spark, pre)
