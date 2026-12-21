import logging
from pathlib import Path

from pyspark.sql import SparkSession

from src.historical_load.utils import execute_sql_file

logger = logging.getLogger(__name__)

EXPECTED_COLUMNS = [
    "AgencyID",
    "LastNameUpper",
    "FirstNameUpper",
    "AddressLine1Upper",
    "AddressLine2Upper",
    "PostalCodeUpper",
    "CreditRating",
    "NetWorth",
    "MarketingNameplate",
    "FromCurrentBatch",
]


def _validate_stg_prospect_latest(spark: SparkSession) -> None:
    """Validate schema, uniqueness, and row accounting for stg_prospect_latest."""
    if not spark.catalog.tableExists("stg_prospect_latest"):
        raise ValueError("Temporary view stg_prospect_latest does not exist")

    df = spark.table("stg_prospect_latest")
    if df.columns != EXPECTED_COLUMNS:
        raise ValueError(
            f"Invalid stg_prospect_latest schema. "
            f"Expected {EXPECTED_COLUMNS}, got {df.columns}"
        )

    expected_current_rows = spark.table("stg_Prospect").count()
    metrics = spark.sql(
        """
        SELECT
            COUNT(*) AS total_rows,
            COUNT(DISTINCT AgencyID) AS distinct_agency_count,
            SUM(CASE WHEN AgencyID IS NULL THEN 1 ELSE 0 END) AS null_agency_count,
            SUM(CASE WHEN FromCurrentBatch THEN 1 ELSE 0 END) AS current_batch_rows
        FROM stg_prospect_latest
        """
    ).first()

    total_rows = metrics["total_rows"]
    if total_rows <= 0:
        raise ValueError("Temporary view stg_prospect_latest is empty")
    if metrics["null_agency_count"] > 0:
        raise ValueError(
            f"stg_prospect_latest has {metrics['null_agency_count']} NULL AgencyID rows"
        )
    if metrics["distinct_agency_count"] != total_rows:
        raise ValueError(
            f"stg_prospect_latest AgencyID uniqueness failed: "
            f"{total_rows} rows vs {metrics['distinct_agency_count']} distinct AgencyIDs"
        )
    if metrics["current_batch_rows"] != expected_current_rows:
        raise ValueError(
            f"stg_prospect_latest current-batch row count mismatch: "
            f"expected {expected_current_rows}, got {metrics['current_batch_rows']}"
        )

    carried_over_rows = total_rows - metrics["current_batch_rows"]
    logger.info(
        "stg_prospect_latest validated: %d total rows (%d current batch, %d carried over)",
        total_rows,
        metrics["current_batch_rows"],
        carried_over_rows,
    )


def load_prospect_latest_view(
    spark: SparkSession, settings, sql_path: str | Path
) -> None:
    """Register the stg_prospect_latest temporary view for the current incremental batch."""
    if not spark.catalog.tableExists("stg_Prospect"):
        raise ValueError("Staging view stg_Prospect does not exist")
    if not spark.catalog.tableExists("Prospect"):
        raise ValueError("Warehouse table Prospect does not exist")

    logger.info("Building stg_prospect_latest temporary view")
    execute_sql_file(
        spark=spark,
        sql_path=Path(sql_path) / "create_stg_prospect_latest.sql",
    )

    if settings.run.debugging:
        _validate_stg_prospect_latest(spark)
