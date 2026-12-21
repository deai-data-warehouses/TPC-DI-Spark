import logging
from pathlib import Path

from pyspark.sql import SparkSession

from src.historical_load.loaders.load_dimaccount import (
    EXPECTED_COLUMNS,
    NOT_NULL_COLUMNS,
)
from src.historical_load.utils import (
    execute_sql_file,
    validate_scd2_dimension,
    validate_table,
)

logger = logging.getLogger(__name__)

REQUIRED_TABLES = [
    "stg_Account",
    "stg_batch_meta",
    "DimAccount",
    "DimCustomer",
    "DimBroker",
    "StatusType",
]


def _snapshot_pre_update_metrics(spark: SparkSession) -> dict:
    """Capture pre-update DimAccount and staging counts for post-load assertions."""
    batch_meta = spark.sql("SELECT BatchID, BatchDate FROM stg_batch_meta LIMIT 1").first()
    if batch_meta is None or batch_meta["BatchDate"] is None:
        raise ValueError(f"Invalid stg_batch_meta row: {batch_meta}")

    dim_stats = spark.sql(
        """
        SELECT
            COUNT(*) AS prev_row_count,
            COUNT(DISTINCT AccountID) AS prev_distinct_accounts
        FROM DimAccount
        """
    ).first()

    change_stats = spark.sql(
        """
        WITH dedup_ids AS (
            SELECT DISTINCT CAST(TRIM(CA_ID) AS BIGINT) AS AccountID
            FROM stg_Account
        )
        SELECT
            (SELECT COUNT(*) FROM dedup_ids) AS acct_file_count,
            (
                SELECT COUNT(*)
                FROM dedup_ids d
                LEFT ANTI JOIN (SELECT DISTINCT AccountID FROM DimAccount) existing
                    ON d.AccountID = existing.AccountID
            ) AS new_acct_count,
            (
                SELECT COUNT(*)
                FROM DimAccount a
                LEFT ANTI JOIN dedup_ids d
                    ON a.AccountID = d.AccountID
                JOIN DimCustomer prev_c
                    ON a.SK_CustomerID = prev_c.SK_CustomerID
                JOIN DimCustomer curr_c
                    ON prev_c.CustomerID = curr_c.CustomerID
                   AND curr_c.IsCurrent = TRUE
                WHERE a.IsCurrent = TRUE
                  AND a.SK_CustomerID <> curr_c.SK_CustomerID
            ) AS cascade_count
        """
    ).first()

    return {
        "batch_id": int(batch_meta["BatchID"]),
        "batch_date": batch_meta["BatchDate"],
        "prev_row_count": dim_stats["prev_row_count"],
        "prev_distinct_accounts": dim_stats["prev_distinct_accounts"],
        "acct_file_count": change_stats["acct_file_count"] or 0,
        "new_acct_count": change_stats["new_acct_count"] or 0,
        "cascade_count": change_stats["cascade_count"] or 0,
    }


def _validate_post_update(spark: SparkSession, pre: dict) -> None:
    """Validate SCD2 invariants, domain values, and DimCustomer/DimBroker FK containment."""
    batch_id = pre["batch_id"]
    batch_date = pre["batch_date"]
    expected_new_versions = pre["acct_file_count"] + pre["cascade_count"]
    expected_row_count = pre["prev_row_count"] + expected_new_versions
    expected_distinct_accounts = pre["prev_distinct_accounts"] + pre["new_acct_count"]

    validate_table(
        spark=spark,
        table_name="DimAccount",
        expected_columns=EXPECTED_COLUMNS,
        expected_row_count=expected_row_count,
        not_null_columns=NOT_NULL_COLUMNS,
    )

    validate_scd2_dimension(
        spark=spark,
        table_name="DimAccount",
        sk_column="SK_AccountID",
        nk_column="AccountID",
        expected_distinct_keys=expected_distinct_accounts,
        expected_batch_id=None,
    )

    issues = spark.sql(
        f"""
        SELECT
            SUM(CASE WHEN Status NOT IN ('Active', 'Inactive') THEN 1 ELSE 0 END) AS invalid_status_count,
            SUM(CASE WHEN TaxStatus NOT IN (0, 1, 2) THEN 1 ELSE 0 END) AS invalid_tax_status_count,
            SUM(
                CASE
                    WHEN BatchID = {batch_id}
                     AND (EffectiveDate <> DATE('{batch_date}') OR NOT IsCurrent)
                    THEN 1 ELSE 0
                END
            ) AS bad_batch_rows,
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
            ) AS active_acct_for_inactive_cust,
            (
                SELECT COUNT(*)
                FROM DimAccount da
                JOIN DimCustomer dc
                    ON da.SK_CustomerID = dc.SK_CustomerID
                WHERE da.IsCurrent = TRUE
                  AND NOT dc.IsCurrent
            ) AS stale_current_customer_fk
        FROM DimAccount
        """
    ).first()

    if issues["invalid_status_count"] > 0:
        raise ValueError(
            f"DimAccount has {issues['invalid_status_count']} rows with invalid Status"
        )
    if issues["invalid_tax_status_count"] > 0:
        raise ValueError(
            f"DimAccount has {issues['invalid_tax_status_count']} rows with invalid TaxStatus"
        )
    if issues["bad_batch_rows"] > 0:
        raise ValueError(
            f"DimAccount has {issues['bad_batch_rows']} Batch {batch_id} rows with invalid EffectiveDate or IsCurrent"
        )
    if issues["bad_customer_fk_count"] != 0:
        raise ValueError(
            f"DimAccount has {issues['bad_customer_fk_count']} rows failing DimCustomer SCD2 FK containment"
        )
    if issues["bad_broker_fk_count"] != 0:
        raise ValueError(
            f"DimAccount has {issues['bad_broker_fk_count']} rows failing DimBroker SCD2 FK containment"
        )
    if issues["active_acct_for_inactive_cust"] > 0:
        raise ValueError(
            f"DimAccount has {issues['active_acct_for_inactive_cust']} non-Inactive rows linked to Inactive DimCustomer records"
        )
    if issues["stale_current_customer_fk"] > 0:
        raise ValueError(
            f"DimAccount has {issues['stale_current_customer_fk']} current rows pointing to non-current DimCustomer records"
        )

    logger.info(
        "DimAccount Batch %d update validated: +%d versions (%d Account.txt, %d customer-cascaded), "
        "total=%d rows (%d accounts)",
        batch_id,
        expected_new_versions,
        pre["acct_file_count"],
        pre["cascade_count"],
        expected_row_count,
        expected_distinct_accounts,
    )


def load_dimaccount(
    spark: SparkSession, settings, sql_path: str | Path
) -> None:
    """Apply incremental SCD Type 2 updates and customer cascades to DimAccount."""
    for table_name in REQUIRED_TABLES:
        if not spark.catalog.tableExists(table_name):
            raise ValueError(f"Required table or view does not exist: {table_name}")

    pre_metrics = _snapshot_pre_update_metrics(spark) if settings.run.debugging else None

    logger.info("Updating DimAccount (incremental)")
    execute_sql_file(
        spark=spark,
        sql_path=Path(sql_path) / "update_dimaccount.sql",
    )

    if settings.run.debugging and pre_metrics is not None:
        _validate_post_update(spark, pre_metrics)
