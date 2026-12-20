import logging
from pathlib import Path

from pyspark.sql import SparkSession

from src.historical_load.utils import execute_sql_file, validate_table

logger = logging.getLogger(__name__)

EXPECTED_COLUMNS = [
    "SK_SecurityID",
    "SK_CompanyID",
    "SK_DateID",
    "PERatio",
    "Yield",
    "FiftyTwoWeekHigh",
    "SK_FiftyTwoWeekHighDate",
    "FiftyTwoWeekLow",
    "SK_FiftyTwoWeekLowDate",
    "ClosePrice",
    "DayHigh",
    "DayLow",
    "Volume",
    "BatchID",
]

NOT_NULL_COLUMNS = [
    "SK_SecurityID",
    "SK_CompanyID",
    "SK_DateID",
    "Yield",
    "FiftyTwoWeekHigh",
    "SK_FiftyTwoWeekHighDate",
    "FiftyTwoWeekLow",
    "SK_FiftyTwoWeekLowDate",
    "ClosePrice",
    "DayHigh",
    "DayLow",
    "Volume",
    "BatchID",
]


def load_factmarkethistory(
    spark: SparkSession, settings, schema_path: str, insert_path: str
) -> None:
    """Load the FactMarketHistory fact table and log missing-earnings alerts to DImessages."""
    if settings.run.debugging:
        expected_row_count = spark.table("stg_DailyMarket").count()

    logger.info("Starting FactMarketHistory load")

    execute_sql_file(
        spark=spark, sql_path=Path(schema_path) / "create_factmarkethistory.sql"
    )
    logger.info("FactMarketHistory table created successfully")

    execute_sql_file(
        spark=spark, sql_path=Path(insert_path) / "insert_factmarkethistory.sql"
    )
    logger.info("FactMarketHistory data and DImessages alerts inserted successfully")

    if settings.run.debugging:
        validate_table(
            spark=spark,
            table_name="FactMarketHistory",
            expected_columns=EXPECTED_COLUMNS,
            expected_row_count=expected_row_count,
            not_null_columns=NOT_NULL_COLUMNS,
        )

        fmh_df = spark.table("FactMarketHistory")
        null_pe_count = fmh_df.filter("PERatio IS NULL").count()
        expected_alert_count = spark.sql(
            """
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
            WHERE fmh.BatchID = 1
            """
        ).first()["cnt"]
        alert_count = (
            spark.table("DImessages")
            .filter(
                "BatchID = 1 "
                "AND MessageSource = 'FactMarketHistory' "
                "AND MessageType = 'Alert' "
                "AND MessageText = 'No earnings for company'"
            )
            .count()
        )
        if alert_count != expected_alert_count:
            raise ValueError(
                f"DImessages alert count mismatch for FactMarketHistory: "
                f"expected {expected_alert_count}, got {alert_count}"
            )
        if null_pe_count < alert_count:
            raise ValueError(
                f"FactMarketHistory has fewer NULL PERatio rows ({null_pe_count}) "
                f"than missing-earnings alerts ({alert_count})"
            )
        logger.info("FactMarketHistory alerts logged to DImessages: %d", alert_count)

        issues = spark.sql(
            """
            SELECT
                SUM(CASE WHEN BatchID <> 1 THEN 1 ELSE 0 END) AS non_batch1_count,
                SUM(
                    CASE
                        WHEN NOT (
                            FiftyTwoWeekLow <= DayLow
                            AND DayLow <= ClosePrice
                            AND ClosePrice <= DayHigh
                            AND DayHigh <= FiftyTwoWeekHigh
                        )
                        THEN 1
                        ELSE 0
                    END
                ) AS boundary_violations,
                (
                    SELECT COUNT(*)
                    FROM FactMarketHistory fmh
                    JOIN DimDate dd
                        ON fmh.SK_DateID = dd.SK_DateID
                    JOIN DimSecurity ds
                        ON fmh.SK_SecurityID = ds.SK_SecurityID
                       AND ds.EffectiveDate <= dd.DateValue
                       AND dd.DateValue < ds.EndDate
                    JOIN DimCompany dc
                        ON fmh.SK_CompanyID = dc.SK_CompanyID
                       AND dc.EffectiveDate <= dd.DateValue
                       AND dd.DateValue < dc.EndDate
                ) AS joined_count
            FROM FactMarketHistory
            """
        ).first()

        if issues["non_batch1_count"] > 0:
            raise ValueError(
                f"FactMarketHistory has {issues['non_batch1_count']} rows with BatchID <> 1"
            )
        if issues["boundary_violations"] > 0:
            raise ValueError(
                f"FactMarketHistory price boundary invariant violated in {issues['boundary_violations']} rows"
            )
        if issues["joined_count"] != expected_row_count:
            raise ValueError(
                f"FactMarketHistory referential/SCD2 join count mismatch: "
                f"expected {expected_row_count}, got {issues['joined_count']}"
            )
