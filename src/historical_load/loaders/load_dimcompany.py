import logging
from pathlib import Path

from pyspark.sql import SparkSession

from src.historical_load.utils import (
    execute_sql_file,
    validate_scd2_dimension,
    validate_table,
)

logger = logging.getLogger(__name__)

VALID_SP_RATINGS = (
    "'AAA', 'AA', 'AA+', 'AA-', 'A', 'A+', 'A-', "
    "'BBB', 'BBB+', 'BBB-', 'BB', 'BB+', 'BB-', "
    "'B', 'B+', 'B-', 'CCC', 'CCC+', 'CCC-', 'CC', 'C', 'D'"
)

EXPECTED_COLUMNS = [
    "SK_CompanyID",
    "CompanyID",
    "Status",
    "Name",
    "Industry",
    "SPrating",
    "isLowGrade",
    "CEO",
    "AddressLine1",
    "AddressLine2",
    "PostalCode",
    "City",
    "StateProv",
    "Country",
    "Description",
    "FoundingDate",
    "IsCurrent",
    "BatchID",
    "EffectiveDate",
    "EndDate",
]

NOT_NULL_COLUMNS = [
    "SK_CompanyID",
    "CompanyID",
    "Status",
    "Name",
    "Industry",
    "CEO",
    "PostalCode",
    "City",
    "StateProv",
    "Description",
    "IsCurrent",
    "BatchID",
    "EffectiveDate",
    "EndDate",
]


def load_dimcompany(
    spark: SparkSession, settings, schema_path: str, insert_path: str
) -> None:
    """Load the DimCompany dimension table and log invalid SPrating alerts to DImessages."""
    logger.info("Starting DimCompany load")

    execute_sql_file(
        spark=spark, sql_path=Path(schema_path) / "create_dimcompany.sql"
    )
    logger.info("DimCompany table created successfully")

    execute_sql_file(
        spark=spark, sql_path=Path(insert_path) / "insert_dimcompany.sql"
    )
    logger.info("DimCompany data and DImessages alerts inserted successfully")

    if settings.run.debugging:
        validate_table(
            spark=spark,
            table_name="DimCompany",
            expected_columns=EXPECTED_COLUMNS,
            expected_row_count=None,
            not_null_columns=NOT_NULL_COLUMNS,
        )

        cmp_stats = spark.sql(
            f"""
            SELECT
                COUNT(*) AS raw_cnt,
                COUNT(DISTINCT CAST(TRIM(CIK) AS BIGINT)) AS distinct_companies,
                SUM(
                    CASE
                        WHEN COALESCE(TRIM(SPrating), '') NOT IN ({VALID_SP_RATINGS})
                        THEN 1 ELSE 0
                    END
                ) AS expected_alerts
            FROM stg_finwire_cmp
            """
        ).first()

        actual_row_count = validate_scd2_dimension(
            spark=spark,
            table_name="DimCompany",
            sk_column="SK_CompanyID",
            nk_column="CompanyID",
            expected_distinct_keys=cmp_stats["distinct_companies"],
            expected_batch_id=1,
        )

        if actual_row_count > cmp_stats["raw_cnt"]:
            raise ValueError(
                f"DimCompany row count ({actual_row_count}) exceeds raw CMP count ({cmp_stats['raw_cnt']})"
            )

        domain_issues = spark.sql(
            f"""
            SELECT
                SUM(CASE WHEN Status NOT IN ('Active', 'Inactive') THEN 1 ELSE 0 END) AS invalid_status_count,
                SUM(CASE WHEN SPrating IS NOT NULL AND SPrating NOT IN ({VALID_SP_RATINGS}) THEN 1 ELSE 0 END) AS invalid_sprating_count,
                SUM(CASE WHEN Industry NOT IN (SELECT DISTINCT IN_NAME FROM Industry) THEN 1 ELSE 0 END) AS invalid_industry_count
            FROM DimCompany
            """
        ).first()

        if domain_issues["invalid_status_count"] > 0:
            raise ValueError(
                f"DimCompany has {domain_issues['invalid_status_count']} rows with invalid Status"
            )
        if domain_issues["invalid_sprating_count"] > 0:
            raise ValueError(
                f"DimCompany has {domain_issues['invalid_sprating_count']} rows with invalid SPrating"
            )
        if domain_issues["invalid_industry_count"] > 0:
            raise ValueError(
                f"DimCompany has {domain_issues['invalid_industry_count']} rows with Industry missing from Industry table"
            )

        expected_alerts = cmp_stats["expected_alerts"] or 0
        alert_count = (
            spark.table("DImessages")
            .filter(
                "BatchID = 1 "
                "AND MessageSource = 'DimCompany' "
                "AND MessageType = 'Alert' "
                "AND MessageText = 'Invalid SPRating'"
            )
            .count()
        )
        if alert_count != expected_alerts:
            raise ValueError(
                f"DImessages alert count mismatch for DimCompany: "
                f"expected {expected_alerts}, got {alert_count}"
            )
        logger.info(
            "DimCompany post-load checks passed: %d rows (%d companies, %d alerts)",
            actual_row_count,
            cmp_stats["distinct_companies"],
            alert_count,
        )
