import logging
from pathlib import Path

from pyspark.sql import SparkSession

from src.historical_load.utils import execute_sql_file, validate_table

logger = logging.getLogger(__name__)

EXPECTED_COLUMNS = [
    "SK_CustomerID",
    "SK_SecurityID",
    "SK_DateID_DatePlaced",
    "SK_DateID_DateRemoved",
    "BatchID",
]

NOT_NULL_COLUMNS = [
    "SK_CustomerID",
    "SK_SecurityID",
    "SK_DateID_DatePlaced",
    "BatchID",
]


def load_factwatches(
    spark: SparkSession, settings, schema_path: str, insert_path: str
) -> None:
    """Load the FactWatches fact table from WatchHistory staging data."""
    if settings.run.debugging:
        wh_df = spark.table("stg_WatchHistory")
        expected_row_count = wh_df.filter("TRIM(W_ACTION) = 'ACTV'").count()
        expected_removed_count = wh_df.filter("TRIM(W_ACTION) = 'CNCL'").count()

    logger.info("Starting FactWatches load")

    execute_sql_file(
        spark=spark, sql_path=Path(schema_path) / "create_factwatches.sql"
    )
    logger.info("FactWatches table created successfully")

    execute_sql_file(
        spark=spark, sql_path=Path(insert_path) / "insert_factwatches.sql"
    )
    logger.info("FactWatches data inserted successfully")

    if settings.run.debugging:
        validate_table(
            spark=spark,
            table_name="FactWatches",
            expected_columns=EXPECTED_COLUMNS,
            expected_row_count=expected_row_count,
            not_null_columns=NOT_NULL_COLUMNS,
        )

        fw_df = spark.table("FactWatches")

        removed_count = fw_df.filter("SK_DateID_DateRemoved IS NOT NULL").count()
        if removed_count != expected_removed_count:
            raise ValueError(
                f"FactWatches removed watch count mismatch: "
                f"expected {expected_removed_count}, got {removed_count}"
            )

        inverted_date_count = fw_df.filter(
            "SK_DateID_DateRemoved IS NOT NULL "
            "AND SK_DateID_DatePlaced > SK_DateID_DateRemoved"
        ).count()
        if inverted_date_count > 0:
            raise ValueError(
                f"FactWatches has {inverted_date_count} rows where "
                f"SK_DateID_DatePlaced > SK_DateID_DateRemoved"
            )

        non_batch1_count = fw_df.filter("BatchID <> 1").count()
        if non_batch1_count > 0:
            raise ValueError(
                f"FactWatches has {non_batch1_count} rows with BatchID <> 1"
            )

        ref_check = spark.sql(
            """
            SELECT
                COUNT(*) AS joined_count,
                SUM(
                    CASE
                        WHEN fw.SK_DateID_DateRemoved IS NOT NULL AND dr.SK_DateID IS NULL
                        THEN 1
                        ELSE 0
                    END
                ) AS missing_removed_dates
            FROM FactWatches fw
            JOIN DimDate dp
                ON fw.SK_DateID_DatePlaced = dp.SK_DateID
            JOIN DimCustomer dc
                ON fw.SK_CustomerID = dc.SK_CustomerID
               AND dc.EffectiveDate <= dp.DateValue
               AND dp.DateValue < dc.EndDate
            JOIN DimSecurity ds
                ON fw.SK_SecurityID = ds.SK_SecurityID
               AND ds.EffectiveDate <= dp.DateValue
               AND dp.DateValue < ds.EndDate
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
            "FactWatches post-load checks passed: %d total watches (%d removed)",
            expected_row_count,
            removed_count,
        )
