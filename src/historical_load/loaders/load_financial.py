from pyspark.sql import SparkSession

from src.historical_load.utils import load_table_from_sql

EXPECTED_COLUMNS = [
    "SK_CompanyID",
    "FI_YEAR",
    "FI_QTR",
    "FI_QTR_START_DATE",
    "FI_REVENUE",
    "FI_NET_EARN",
    "FI_BASIC_EPS",
    "FI_DILUT_EPS",
    "FI_MARGIN",
    "FI_INVENTORY",
    "FI_ASSETS",
    "FI_LIABILITY",
    "FI_OUT_BASIC",
    "FI_OUT_DILUT",
]


def load_financial(
    spark: SparkSession, settings, schema_path: str, insert_path: str
) -> None:
    """Load the Financial table from FINWIRE financial records."""
    load_table_from_sql(
        spark=spark,
        settings=settings,
        schema_path=schema_path,
        insert_path=insert_path,
        table_name="Financial",
        source_view="stg_finwire_fin",
        expected_columns=EXPECTED_COLUMNS,
    )

    if settings.run.debugging:
        issues = spark.sql(
            """
            SELECT
                SUM(CASE WHEN FI_QTR NOT IN (1, 2, 3, 4) THEN 1 ELSE 0 END) AS invalid_qtr_count,
                SUM(
                    CASE
                        WHEN FI_YEAR <> YEAR(FI_QTR_START_DATE)
                          OR MONTH(FI_QTR_START_DATE) <> (FI_QTR - 1) * 3 + 1
                          OR DAY(FI_QTR_START_DATE) <> 1
                        THEN 1
                        ELSE 0
                    END
                ) AS invalid_qtr_start_count,
                (SELECT COUNT(*) FROM Financial) - (
                    SELECT COUNT(*)
                    FROM Financial f
                    JOIN DimCompany dc
                        ON f.SK_CompanyID = dc.SK_CompanyID
                ) AS bad_company_fk_count
            FROM Financial
            """
        ).first()

        if issues["invalid_qtr_count"] > 0:
            raise ValueError(
                f"Financial has {issues['invalid_qtr_count']} rows with invalid FI_QTR"
            )
        if issues["invalid_qtr_start_count"] > 0:
            raise ValueError(
                f"Financial has {issues['invalid_qtr_start_count']} rows with invalid FI_QTR_START_DATE"
            )
        if issues["bad_company_fk_count"] != 0:
            raise ValueError(
                f"Financial has {issues['bad_company_fk_count']} rows failing DimCompany SK_CompanyID FK"
            )