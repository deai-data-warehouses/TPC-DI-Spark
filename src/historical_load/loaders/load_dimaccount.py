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
    "SK_AccountID",
    "AccountID",
    "SK_BrokerID",
    "SK_CustomerID",
    "Status",
    "AccountDesc",
    "TaxStatus",
    "IsCurrent",
    "BatchID",
    "EffectiveDate",
    "EndDate",
]

NOT_NULL_COLUMNS = [
    "SK_AccountID",
    "AccountID",
    "SK_BrokerID",
    "SK_CustomerID",
    "Status",
    "IsCurrent",
    "BatchID",
    "EffectiveDate",
    "EndDate",
]


def _validate_dimaccount(spark: SparkSession) -> int:
    """Run schema, SCD Type 2, domain, and referential integrity checks on DimAccount."""
    validate_table(
        spark=spark,
        table_name="DimAccount",
        expected_columns=EXPECTED_COLUMNS,
        expected_row_count=None,
        not_null_columns=NOT_NULL_COLUMNS,
    )

    expected_distinct_accounts = spark.sql(
        """
        SELECT COUNT(DISTINCT CAST(TRIM(acct.CA_ID) AS BIGINT)) AS cnt
        FROM stg_customermgmt
        LATERAL VIEW explode(Customer.Account) AS acct
        """
    ).first()["cnt"]

    actual_row_count = validate_scd2_dimension(
        spark=spark,
        table_name="DimAccount",
        sk_column="SK_AccountID",
        nk_column="AccountID",
        expected_distinct_keys=expected_distinct_accounts,
        expected_batch_id=1,
    )

    domain_issues = spark.sql(
        """
        SELECT
            SUM(CASE WHEN Status NOT IN ('Active', 'Inactive') THEN 1 ELSE 0 END) AS invalid_status_count,
            SUM(CASE WHEN TaxStatus NOT IN (0, 1, 2) THEN 1 ELSE 0 END) AS invalid_tax_status_count
        FROM DimAccount
        """
    ).first()

    if domain_issues["invalid_status_count"] > 0:
        raise ValueError(
            f"DimAccount has {domain_issues['invalid_status_count']} rows with invalid Status"
        )
    if domain_issues["invalid_tax_status_count"] > 0:
        raise ValueError(
            f"DimAccount has {domain_issues['invalid_tax_status_count']} rows with invalid TaxStatus"
        )

    ref_issues = spark.sql(
        """
        SELECT
            (SELECT COUNT(*) FROM DimAccount) - (
                SELECT COUNT(*)
                FROM DimAccount da
                JOIN DimCustomer dc
                    ON da.SK_CustomerID = dc.SK_CustomerID
                   AND dc.EffectiveDate <= da.EffectiveDate
                   AND da.EndDate <= dc.EndDate
            ) AS bad_customer_fk_count,
            (SELECT COUNT(*) FROM DimAccount) - (
                SELECT COUNT(*)
                FROM DimAccount da
                JOIN DimBroker db
                    ON da.SK_BrokerID = db.SK_BrokerID
                   AND db.EffectiveDate <= da.EffectiveDate
                   AND da.EndDate <= db.EndDate
            ) AS bad_broker_fk_count,
            (
                SELECT COUNT(*)
                FROM DimAccount da
                JOIN DimCustomer dc
                    ON da.SK_CustomerID = dc.SK_CustomerID
                WHERE dc.Status = 'Inactive'
                  AND da.Status <> 'Inactive'
            ) AS active_acct_for_inactive_cust
        """
    ).first()

    if ref_issues["bad_customer_fk_count"] != 0:
        raise ValueError(
            f"DimAccount has {ref_issues['bad_customer_fk_count']} rows failing DimCustomer SCD2 FK containment"
        )
    if ref_issues["bad_broker_fk_count"] != 0:
        raise ValueError(
            f"DimAccount has {ref_issues['bad_broker_fk_count']} rows failing DimBroker SCD2 FK containment"
        )
    if ref_issues["active_acct_for_inactive_cust"] > 0:
        raise ValueError(
            f"DimAccount has {ref_issues['active_acct_for_inactive_cust']} non-Inactive rows linked to Inactive DimCustomer records"
        )

    return actual_row_count


def load_dimaccount(
    spark: SparkSession, settings, schema_path: str, insert_path: str
) -> None:
    """Load the DimAccount dimension table into the Data Warehouse."""
    logger.info("Starting DimAccount load")

    execute_sql_file(
        spark=spark, sql_path=Path(schema_path) / "create_dimaccount.sql"
    )
    logger.info("DimAccount table created successfully")

    execute_sql_file(
        spark=spark, sql_path=Path(insert_path) / "insert_dimaccount.sql"
    )
    logger.info("DimAccount data inserted successfully")

    if settings.run.debugging:
        actual_row_count = _validate_dimaccount(spark)
        logger.info(
            "DimAccount post-load checks passed: %d rows", actual_row_count
        )
