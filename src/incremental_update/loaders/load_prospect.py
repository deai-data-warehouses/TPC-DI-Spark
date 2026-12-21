import logging
from pathlib import Path

from pyspark.sql import SparkSession

from src.historical_load.loaders.load_prospect import (
    EXPECTED_COLUMNS,
    NOT_NULL_COLUMNS,
)
from src.historical_load.utils import execute_sql_file, validate_table

logger = logging.getLogger(__name__)

REQUIRED_TABLES = [
    "stg_Prospect",
    "stg_batch_meta",
    "Prospect",
    "DimCustomer",
    "DimDate",
    "DImessages",
]


def _compute_pre_merge_counts(spark: SparkSession) -> dict:
    """Compute source, insert, and changed-field update counts before MERGE INTO Prospect."""
    batch_meta = spark.sql(
        """
        SELECT
            bm.BatchID,
            d.SK_DateID AS batch_date_sk
        FROM stg_batch_meta bm
        JOIN DimDate d
            ON bm.BatchDate = d.DateValue
        LIMIT 1
        """
    ).first()
    if batch_meta is None:
        raise ValueError("Could not resolve stg_batch_meta.BatchDate in DimDate")

    prev_row_count = spark.table("Prospect").count()

    counts = spark.sql(
        """
        WITH parsed_source AS (
            SELECT
                TRIM(AgencyID) AS AgencyID,
                TRIM(LastName) AS LastName,
                TRIM(FirstName) AS FirstName,
                NULLIF(TRIM(MiddleInitial), '') AS MiddleInitial,
                NULLIF(TRIM(Gender), '') AS Gender,
                NULLIF(TRIM(AddressLine1), '') AS AddressLine1,
                NULLIF(TRIM(AddressLine2), '') AS AddressLine2,
                NULLIF(TRIM(PostalCode), '') AS PostalCode,
                TRIM(City) AS City,
                TRIM(State) AS State,
                NULLIF(TRIM(Country), '') AS Country,
                NULLIF(TRIM(Phone), '') AS Phone,
                TRY_CAST(NULLIF(TRIM(Income), '') AS INT) AS Income,
                TRY_CAST(NULLIF(TRIM(NumberCars), '') AS INT) AS NumberCars,
                TRY_CAST(NULLIF(TRIM(NumberChildren), '') AS INT) AS NumberChildren,
                NULLIF(TRIM(MaritalStatus), '') AS MaritalStatus,
                TRY_CAST(NULLIF(TRIM(Age), '') AS INT) AS Age,
                TRY_CAST(NULLIF(TRIM(CreditRating), '') AS INT) AS CreditRating,
                NULLIF(TRIM(OwnOrRentFlag), '') AS OwnOrRentFlag,
                NULLIF(TRIM(Employer), '') AS Employer,
                TRY_CAST(NULLIF(TRIM(NumberCreditCards), '') AS INT) AS NumberCreditCards,
                TRY_CAST(NULLIF(TRIM(NetWorth), '') AS BIGINT) AS NetWorth
            FROM stg_Prospect
        )
        SELECT
            COUNT(*) AS source_rows,
            SUM(CASE WHEN existing.AgencyID IS NULL THEN 1 ELSE 0 END) AS inserted_rows,
            SUM(
                CASE
                    WHEN existing.AgencyID IS NOT NULL
                     AND NOT (
                         existing.LastName <=> src.LastName
                         AND existing.FirstName <=> src.FirstName
                         AND existing.MiddleInitial <=> src.MiddleInitial
                         AND existing.Gender <=> src.Gender
                         AND existing.AddressLine1 <=> src.AddressLine1
                         AND existing.AddressLine2 <=> src.AddressLine2
                         AND existing.PostalCode <=> src.PostalCode
                         AND existing.City <=> src.City
                         AND existing.State <=> src.State
                         AND existing.Country <=> src.Country
                         AND existing.Phone <=> src.Phone
                         AND existing.Income <=> src.Income
                         AND existing.NumberCars <=> src.NumberCars
                         AND existing.NumberChildren <=> src.NumberChildren
                         AND existing.MaritalStatus <=> src.MaritalStatus
                         AND existing.Age <=> src.Age
                         AND existing.CreditRating <=> src.CreditRating
                         AND existing.OwnOrRentFlag <=> src.OwnOrRentFlag
                         AND existing.Employer <=> src.Employer
                         AND existing.NumberCreditCards <=> src.NumberCreditCards
                         AND existing.NetWorth <=> src.NetWorth
                     )
                    THEN 1 ELSE 0
                END
            ) AS updated_rows
        FROM parsed_source src
        LEFT JOIN Prospect existing
            ON src.AgencyID = existing.AgencyID
        """
    ).first()

    return {
        "batch_id": int(batch_meta["BatchID"]),
        "batch_date_sk": int(batch_meta["batch_date_sk"]),
        "prev_row_count": prev_row_count,
        "source_rows": int(counts["source_rows"] or 0),
        "inserted_rows": int(counts["inserted_rows"] or 0),
        "updated_rows": int(counts["updated_rows"] or 0),
    }


def _validate_post_update(spark: SparkSession, pre: dict) -> None:
    """Validate Prospect schema, dates, Country, IsCustomer, DimCustomer sync, and Status logs."""
    batch_id = pre["batch_id"]
    batch_date_sk = pre["batch_date_sk"]
    expected_row_count = pre["prev_row_count"] + pre["inserted_rows"]

    validate_table(
        spark=spark,
        table_name="Prospect",
        expected_columns=EXPECTED_COLUMNS,
        expected_row_count=expected_row_count,
        not_null_columns=NOT_NULL_COLUMNS,
    )

    issues = spark.sql(
        f"""
        SELECT
            COUNT(*) - COUNT(DISTINCT AgencyID) AS duplicate_agency_count,
            SUM(CASE WHEN SK_RecordDateID < SK_UpdateDateID THEN 1 ELSE 0 END) AS inverted_date_count,
            SUM(CASE WHEN Country IS NOT NULL AND Country NOT IN ('Canada', 'United States of America') THEN 1 ELSE 0 END) AS bad_country_count,
            SUM(CASE WHEN BatchID = {batch_id} AND SK_RecordDateID <> {batch_date_sk} THEN 1 ELSE 0 END) AS bad_record_date_count,
            SUM(CASE WHEN IsCustomer THEN 1 ELSE 0 END) AS is_customer_true_count,
            (SELECT COUNT(*) FROM Prospect) - (
                SELECT COUNT(*)
                FROM Prospect p
                JOIN DimDate dr ON p.SK_RecordDateID = dr.SK_DateID
                JOIN DimDate du ON p.SK_UpdateDateID = du.SK_DateID
            ) AS bad_date_fk_count,
            (
                SELECT COUNT(*)
                FROM Prospect p
                WHERE p.IsCustomer <> CASE
                    WHEN EXISTS (
                        SELECT 1
                        FROM DimCustomer c
                        WHERE c.IsCurrent = TRUE
                          AND c.Status = 'Active'
                          AND UPPER(TRIM(c.FirstName)) = UPPER(TRIM(p.FirstName))
                          AND UPPER(TRIM(c.LastName)) = UPPER(TRIM(p.LastName))
                          AND UPPER(TRIM(c.AddressLine1)) = UPPER(TRIM(p.AddressLine1))
                          AND UPPER(COALESCE(TRIM(c.AddressLine2), '')) = UPPER(COALESCE(TRIM(p.AddressLine2), ''))
                          AND UPPER(TRIM(c.PostalCode)) = UPPER(TRIM(p.PostalCode))
                    ) THEN TRUE
                    ELSE FALSE
                END
            ) AS is_customer_mismatch_count,
            (
                SELECT COUNT(*)
                FROM DimCustomer c
                WHERE c.AgencyID IS NOT NULL
                  AND c.IsCurrent = TRUE
            ) - (
                SELECT COUNT(*)
                FROM DimCustomer c
                JOIN Prospect p
                    ON UPPER(c.FirstName || c.LastName || c.AddressLine1 || COALESCE(c.AddressLine2, '') || c.PostalCode)
                     = UPPER(p.FirstName || p.LastName || p.AddressLine1 || COALESCE(p.AddressLine2, '') || p.PostalCode)
                   AND COALESCE(c.CreditRating, 0) = COALESCE(p.CreditRating, 0)
                   AND COALESCE(c.NetWorth, 0) = COALESCE(p.NetWorth, 0)
                   AND COALESCE(c.MarketingNameplate, '') = COALESCE(p.MarketingNameplate, '')
                WHERE c.IsCurrent = TRUE
            ) AS demographic_audit_diff
        FROM Prospect
        """
    ).first()

    if issues["duplicate_agency_count"] > 0:
        raise ValueError(
            f"Prospect has {issues['duplicate_agency_count']} duplicate AgencyID values"
        )
    if issues["inverted_date_count"] > 0:
        raise ValueError(
            f"Prospect has {issues['inverted_date_count']} rows with SK_RecordDateID < SK_UpdateDateID"
        )
    if issues["bad_country_count"] > 0:
        raise ValueError(
            f"Prospect has {issues['bad_country_count']} rows with invalid Country"
        )
    if issues["bad_record_date_count"] > 0:
        raise ValueError(
            f"Prospect has {issues['bad_record_date_count']} Batch {batch_id} rows with SK_RecordDateID <> {batch_date_sk}"
        )
    if issues["bad_date_fk_count"] != 0:
        raise ValueError(
            f"Prospect has {issues['bad_date_fk_count']} rows failing DimDate FK"
        )
    if issues["is_customer_mismatch_count"] > 0:
        raise ValueError(
            f"Prospect has {issues['is_customer_mismatch_count']} rows with stale IsCustomer"
        )
    if issues["demographic_audit_diff"] != 0:
        raise ValueError(
            f"Prospect/DimCustomer demographic sync audit diff = {issues['demographic_audit_diff']}"
        )

    expected_status = {
        "Source rows": str(pre["source_rows"]),
        "Inserted rows": str(pre["inserted_rows"]),
        "Updated rows": str(pre["updated_rows"]),
    }
    status_rows = (
        spark.table("DImessages")
        .filter(
            f"BatchID = {batch_id} AND MessageSource = 'Prospect' AND MessageType = 'Status'"
        )
        .collect()
    )
    actual_status = {r["MessageText"]: r["MessageData"] for r in status_rows}
    if len(status_rows) != 3 or actual_status != expected_status:
        raise ValueError(
            f"DImessages Prospect Status mismatch for Batch {batch_id}: "
            f"expected {expected_status}, got {status_rows}"
        )

    logger.info(
        "Prospect Batch %d update validated: total=%d rows (source=%d, inserted=%d, updated=%d, IsCustomer=TRUE: %d)",
        batch_id,
        expected_row_count,
        pre["source_rows"],
        pre["inserted_rows"],
        pre["updated_rows"],
        issues["is_customer_true_count"],
    )


def load_prospect(
    spark: SparkSession, settings, sql_path: str | Path
) -> None:
    """Merge stg_Prospect into Prospect, refresh IsCustomer, and log Status counts to DImessages."""
    for table_name in REQUIRED_TABLES:
        if not spark.catalog.tableExists(table_name):
            raise ValueError(f"Required table or view does not exist: {table_name}")

    pre = _compute_pre_merge_counts(spark)
    spark.sql(
        f"""
        CREATE OR REPLACE TEMP VIEW stg_prospect_merge_counts AS
        SELECT
            CAST({pre['source_rows']} AS BIGINT) AS source_rows,
            CAST({pre['inserted_rows']} AS BIGINT) AS inserted_rows,
            CAST({pre['updated_rows']} AS BIGINT) AS updated_rows
        """
    )

    logger.info("Updating Prospect (incremental)")
    try:
        execute_sql_file(
            spark=spark,
            sql_path=Path(sql_path) / "update_prospect.sql",
        )
    finally:
        spark.catalog.dropTempView("stg_prospect_merge_counts")

    if settings.run.debugging:
        _validate_post_update(spark, pre)
