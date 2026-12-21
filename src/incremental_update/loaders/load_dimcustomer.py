import logging
from pathlib import Path

from pyspark.sql import SparkSession

from src.historical_load.loaders.load_dimcustomer import (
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
    "stg_Customer",
    "stg_batch_meta",
    "stg_prospect_latest",
    "DimCustomer",
    "StatusType",
    "TaxRate",
    "DImessages",
]


def _snapshot_pre_update_metrics(spark: SparkSession) -> dict:
    """Capture pre-update counts so post-update validations can assert exact deltas."""
    batch_meta = spark.sql("SELECT BatchID, BatchDate FROM stg_batch_meta LIMIT 1").first()
    if batch_meta is None or batch_meta["BatchDate"] is None:
        raise ValueError(f"Invalid stg_batch_meta row: {batch_meta}")

    dim_stats = spark.sql(
        """
        SELECT
            COUNT(*) AS prev_row_count,
            COUNT(DISTINCT CustomerID) AS prev_distinct_customers
        FROM DimCustomer
        """
    ).first()

    file_stats = spark.sql(
        """
        WITH dedup_ids AS (
            SELECT DISTINCT CAST(TRIM(C_ID) AS BIGINT) AS CustomerID
            FROM stg_Customer
        )
        SELECT
            (SELECT COUNT(*) FROM dedup_ids) AS cust_file_count,
            (
                SELECT COUNT(*)
                FROM dedup_ids d
                LEFT ANTI JOIN (SELECT DISTINCT CustomerID FROM DimCustomer) existing
                    ON d.CustomerID = existing.CustomerID
            ) AS new_cust_count,
            (
                SELECT COUNT(*)
                FROM DimCustomer c
                LEFT ANTI JOIN dedup_ids d
                    ON c.CustomerID = d.CustomerID
                LEFT JOIN stg_prospect_latest p
                    ON UPPER(c.LastName) = p.LastNameUpper
                   AND UPPER(c.FirstName) = p.FirstNameUpper
                   AND UPPER(c.AddressLine1) = p.AddressLine1Upper
                   AND UPPER(COALESCE(c.AddressLine2, '')) = p.AddressLine2Upper
                   AND UPPER(c.PostalCode) = p.PostalCodeUpper
                WHERE c.IsCurrent = TRUE
                  AND NOT (
                      c.AgencyID <=> p.AgencyID
                      AND c.CreditRating <=> p.CreditRating
                      AND c.NetWorth <=> p.NetWorth
                      AND c.MarketingNameplate <=> p.MarketingNameplate
                  )
            ) AS prospect_only_count
        """
    ).first()

    alert_stats = spark.sql(
        """
        SELECT
            SUM(
                CASE
                    WHEN C_TIER IS NULL OR TRIM(C_TIER) NOT IN ('1', '2', '3')
                    THEN 1 ELSE 0
                END
            ) AS expected_tier_alerts,
            SUM(
                CASE
                    WHEN CAST(TRIM(C_DOB) AS DATE) < ADD_MONTHS(bm.BatchDate, -1200)
                      OR CAST(TRIM(C_DOB) AS DATE) > bm.BatchDate
                    THEN 1 ELSE 0
                END
            ) AS expected_dob_alerts
        FROM stg_Customer
        CROSS JOIN (SELECT BatchDate FROM stg_batch_meta LIMIT 1) bm
        """
    ).first()

    return {
        "batch_id": int(batch_meta["BatchID"]),
        "batch_date": batch_meta["BatchDate"],
        "prev_row_count": dim_stats["prev_row_count"],
        "prev_distinct_customers": dim_stats["prev_distinct_customers"],
        "cust_file_count": file_stats["cust_file_count"] or 0,
        "new_cust_count": file_stats["new_cust_count"] or 0,
        "prospect_only_count": file_stats["prospect_only_count"] or 0,
        "expected_tier_alerts": alert_stats["expected_tier_alerts"] or 0,
        "expected_dob_alerts": alert_stats["expected_dob_alerts"] or 0,
    }


def _validate_post_update(spark: SparkSession, pre: dict) -> None:
    """Validate SCD2 invariants, domain/FK rules, demographic sync, and DImessages alerts."""
    batch_id = pre["batch_id"]
    batch_date = pre["batch_date"]
    expected_new_versions = pre["cust_file_count"] + pre["prospect_only_count"]
    expected_row_count = pre["prev_row_count"] + expected_new_versions
    expected_distinct_customers = pre["prev_distinct_customers"] + pre["new_cust_count"]

    validate_table(
        spark=spark,
        table_name="DimCustomer",
        expected_columns=EXPECTED_COLUMNS,
        expected_row_count=expected_row_count,
        not_null_columns=NOT_NULL_COLUMNS,
    )

    validate_scd2_dimension(
        spark=spark,
        table_name="DimCustomer",
        sk_column="SK_CustomerID",
        nk_column="CustomerID",
        expected_distinct_keys=expected_distinct_customers,
        expected_batch_id=None,
    )

    issues = spark.sql(
        f"""
        SELECT
            SUM(CASE WHEN Status NOT IN ('Active', 'Inactive') THEN 1 ELSE 0 END) AS invalid_status_count,
            SUM(CASE WHEN Gender NOT IN ('M', 'F', 'U') THEN 1 ELSE 0 END) AS invalid_gender_count,
            SUM(
                CASE
                    WHEN BatchID = {batch_id}
                     AND (EffectiveDate <> DATE('{batch_date}') OR NOT IsCurrent)
                    THEN 1 ELSE 0
                END
            ) AS bad_batch_rows,
            (SELECT COUNT(*) FROM DimCustomer) - (
                SELECT COUNT(*)
                FROM DimCustomer c
                JOIN TaxRate t
                    ON c.LocalTaxRateDesc = t.TX_NAME
                   AND c.LocalTaxRate = t.TX_RATE
            ) AS bad_local_tax_count,
            (SELECT COUNT(*) FROM DimCustomer) - (
                SELECT COUNT(*)
                FROM DimCustomer c
                JOIN TaxRate t
                    ON c.NationalTaxRateDesc = t.TX_NAME
                   AND c.NationalTaxRate = t.TX_RATE
            ) AS bad_nat_tax_count,
            (
                SELECT COUNT(*)
                FROM DimCustomer c
                LEFT JOIN stg_prospect_latest p
                    ON UPPER(c.LastName) = p.LastNameUpper
                   AND UPPER(c.FirstName) = p.FirstNameUpper
                   AND UPPER(c.AddressLine1) = p.AddressLine1Upper
                   AND UPPER(COALESCE(c.AddressLine2, '')) = p.AddressLine2Upper
                   AND UPPER(c.PostalCode) = p.PostalCodeUpper
                WHERE c.IsCurrent = TRUE
                  AND NOT (
                      c.AgencyID <=> p.AgencyID
                      AND c.CreditRating <=> p.CreditRating
                      AND c.NetWorth <=> p.NetWorth
                      AND c.MarketingNameplate <=> p.MarketingNameplate
                  )
            ) AS demographic_mismatch_count
        FROM DimCustomer
        """
    ).first()

    if issues["invalid_status_count"] > 0:
        raise ValueError(
            f"DimCustomer has {issues['invalid_status_count']} rows with invalid Status"
        )
    if issues["invalid_gender_count"] > 0:
        raise ValueError(
            f"DimCustomer has {issues['invalid_gender_count']} rows with invalid Gender"
        )
    if issues["bad_batch_rows"] > 0:
        raise ValueError(
            f"DimCustomer has {issues['bad_batch_rows']} Batch {batch_id} rows with invalid EffectiveDate or IsCurrent"
        )
    if issues["bad_local_tax_count"] != 0:
        raise ValueError(
            f"DimCustomer has {issues['bad_local_tax_count']} rows failing LocalTaxRate FK check"
        )
    if issues["bad_nat_tax_count"] != 0:
        raise ValueError(
            f"DimCustomer has {issues['bad_nat_tax_count']} rows failing NationalTaxRate FK check"
        )
    if issues["demographic_mismatch_count"] > 0:
        raise ValueError(
            f"DimCustomer has {issues['demographic_mismatch_count']} current rows out of sync with stg_prospect_latest"
        )

    actual_tier_alerts = (
        spark.table("DImessages")
        .filter(
            f"BatchID = {batch_id} AND MessageSource = 'DimCustomer' "
            "AND MessageType = 'Alert' AND MessageText = 'Invalid customer tier'"
        )
        .count()
    )
    if actual_tier_alerts != pre["expected_tier_alerts"]:
        raise ValueError(
            f"DImessages invalid tier alert count mismatch for Batch {batch_id}: "
            f"expected {pre['expected_tier_alerts']}, got {actual_tier_alerts}"
        )

    actual_dob_alerts = (
        spark.table("DImessages")
        .filter(
            f"BatchID = {batch_id} AND MessageSource = 'DimCustomer' "
            "AND MessageType = 'Alert' AND MessageText = 'DOB out of range'"
        )
        .count()
    )
    if actual_dob_alerts != pre["expected_dob_alerts"]:
        raise ValueError(
            f"DImessages DOB alert count mismatch for Batch {batch_id}: "
            f"expected {pre['expected_dob_alerts']}, got {actual_dob_alerts}"
        )

    logger.info(
        "DimCustomer Batch %d update validated: +%d versions (%d Customer.txt, %d Prospect-driven), "
        "total=%d rows (%d customers), alerts=(%d tier, %d DOB)",
        batch_id,
        expected_new_versions,
        pre["cust_file_count"],
        pre["prospect_only_count"],
        expected_row_count,
        expected_distinct_customers,
        actual_tier_alerts,
        actual_dob_alerts,
    )


def load_dimcustomer(
    spark: SparkSession, settings, sql_path: str | Path
) -> None:
    """Apply incremental SCD Type 2 updates and alerts to DimCustomer for the current batch."""
    for table_name in REQUIRED_TABLES:
        if not spark.catalog.tableExists(table_name):
            raise ValueError(f"Required table or view does not exist: {table_name}")

    pre_metrics = _snapshot_pre_update_metrics(spark) if settings.run.debugging else None

    logger.info("Updating DimCustomer (incremental)")
    execute_sql_file(
        spark=spark,
        sql_path=Path(sql_path) / "update_dimcustomer.sql",
    )

    if settings.run.debugging and pre_metrics is not None:
        _validate_post_update(spark, pre_metrics)
