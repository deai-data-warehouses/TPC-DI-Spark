import logging
from pathlib import Path

from pyspark.sql import SparkSession

from src.historical_load.utils import (
    execute_sql_file,
    validate_scd2_dimension,
    validate_table,
)

logger = logging.getLogger(__name__)

EXPECTED_COLUMNS = [
    "SK_SecurityID",
    "Symbol",
    "Issue",
    "Status",
    "Name",
    "ExchangeID",
    "SK_CompanyID",
    "SharesOutstanding",
    "FirstTrade",
    "FirstTradeOnExchange",
    "Dividend",
    "IsCurrent",
    "BatchID",
    "EffectiveDate",
    "EndDate",
]

NOT_NULL_COLUMNS = EXPECTED_COLUMNS


def load_dimsecurity(
    spark: SparkSession, settings, schema_path: str, insert_path: str
) -> None:
    """Load the DimSecurity history-tracking dimension."""
    logger.info("Starting DimSecurity load")

    execute_sql_file(
        spark=spark, sql_path=Path(schema_path) / "create_dimsecurity.sql"
    )
    logger.info("DimSecurity table created successfully")

    execute_sql_file(
        spark=spark, sql_path=Path(insert_path) / "insert_dimsecurity.sql"
    )
    logger.info("DimSecurity data inserted successfully")

    if settings.run.debugging:
        validate_table(
            spark=spark,
            table_name="DimSecurity",
            expected_columns=EXPECTED_COLUMNS,
            expected_row_count=None,
            not_null_columns=NOT_NULL_COLUMNS,
        )

        expected_distinct_symbols = spark.sql(
            "SELECT COUNT(DISTINCT TRIM(Symbol)) AS cnt FROM stg_finwire_sec"
        ).first()["cnt"]

        actual_row_count = validate_scd2_dimension(
            spark=spark,
            table_name="DimSecurity",
            sk_column="SK_SecurityID",
            nk_column="Symbol",
            expected_distinct_keys=expected_distinct_symbols,
            expected_batch_id=1,
        )

        domain_issues = spark.sql(
            """
            SELECT
                SUM(CASE WHEN Status NOT IN ('Active', 'Inactive') THEN 1 ELSE 0 END) AS invalid_status_count,
                SUM(CASE WHEN ExchangeID NOT IN ('NYSE', 'NASDAQ', 'AMEX', 'PCX') THEN 1 ELSE 0 END) AS invalid_exchange_count,
                SUM(CASE WHEN Issue NOT IN ('COMMON', 'PREF_A', 'PREF_B', 'PREF_C', 'PREF_D') THEN 1 ELSE 0 END) AS invalid_issue_count,
                (SELECT COUNT(*) FROM DimSecurity) - (
                    SELECT COUNT(*)
                    FROM DimSecurity ds
                    JOIN DimCompany dc
                        ON ds.SK_CompanyID = dc.SK_CompanyID
                       AND dc.EffectiveDate <= ds.EffectiveDate
                       AND ds.EndDate <= dc.EndDate
                ) AS bad_company_fk_count
            FROM DimSecurity
            """
        ).first()

        if domain_issues["invalid_status_count"] > 0:
            raise ValueError(
                f"DimSecurity has {domain_issues['invalid_status_count']} rows with invalid Status"
            )
        if domain_issues["invalid_exchange_count"] > 0:
            raise ValueError(
                f"DimSecurity has {domain_issues['invalid_exchange_count']} rows with invalid ExchangeID"
            )
        if domain_issues["invalid_issue_count"] > 0:
            raise ValueError(
                f"DimSecurity has {domain_issues['invalid_issue_count']} rows with invalid Issue"
            )
        if domain_issues["bad_company_fk_count"] != 0:
            raise ValueError(
                f"DimSecurity has {domain_issues['bad_company_fk_count']} rows failing DimCompany SCD2 FK containment"
            )

        logger.info(
            "DimSecurity post-load checks passed: %d rows (%d symbols)",
            actual_row_count,
            expected_distinct_symbols,
        )
