import logging
from pathlib import Path

from pyspark.sql import SparkSession

from src.historical_load.utils import execute_sql_file, validate_table

logger = logging.getLogger(__name__)

EXPECTED_COLUMNS = [
    "TradeID",
    "CurrentTradeID",
    "SK_CustomerID",
    "SK_AccountID",
    "SK_SecurityID",
    "SK_CompanyID",
    "SK_DateID",
    "SK_TimeID",
    "CurrentPrice",
    "CurrentHolding",
    "BatchID",
]

NOT_NULL_COLUMNS = [
    "TradeID",
    "CurrentTradeID",
    "SK_CustomerID",
    "SK_AccountID",
    "SK_SecurityID",
    "SK_CompanyID",
    "SK_DateID",
    "SK_TimeID",
    "CurrentHolding",
    "BatchID",
]


def load_factholdings(
    spark: SparkSession, settings, schema_path: str, insert_path: str
) -> None:
    """Load the FactHoldings fact table from HoldingHistory staging data and DimTrade."""
    if settings.run.debugging:
        expected_row_count = spark.table("stg_HoldingHistory").count()

    logger.info("Starting FactHoldings load")

    execute_sql_file(
        spark=spark, sql_path=Path(schema_path) / "create_factholdings.sql"
    )
    logger.info("FactHoldings table created successfully")

    execute_sql_file(
        spark=spark, sql_path=Path(insert_path) / "insert_factholdings.sql"
    )
    logger.info("FactHoldings data inserted successfully")

    if settings.run.debugging:
        validate_table(
            spark=spark,
            table_name="FactHoldings",
            expected_columns=EXPECTED_COLUMNS,
            expected_row_count=expected_row_count,
            not_null_columns=NOT_NULL_COLUMNS,
        )

        fh_df = spark.table("FactHoldings")

        non_batch1_count = fh_df.filter("BatchID <> 1").count()
        if non_batch1_count > 0:
            raise ValueError(
                f"FactHoldings has {non_batch1_count} rows with BatchID <> 1"
            )

        non_positive_price_count = fh_df.filter(
            "CurrentPrice IS NOT NULL AND CurrentPrice <= 0"
        ).count()
        if non_positive_price_count > 0:
            raise ValueError(
                f"FactHoldings has {non_positive_price_count} rows with CurrentPrice <= 0"
            )

        # Per tpcdi_audit.sql, dimension SCD2 checks use EffectiveDate <= dd.DateValue
        # because a dimension record may have changed between trade creation and completion.
        joined_count = spark.sql(
            """
            SELECT COUNT(*) AS joined_count
            FROM FactHoldings fh
            JOIN DimTrade dt
                ON fh.CurrentTradeID = dt.TradeID
               AND fh.SK_DateID = dt.SK_CloseDateID
               AND fh.SK_TimeID = dt.SK_CloseTimeID
            JOIN DimDate dd
                ON fh.SK_DateID = dd.SK_DateID
            JOIN DimTime dt_time
                ON fh.SK_TimeID = dt_time.SK_TimeID
            JOIN DimCustomer dcu
                ON fh.SK_CustomerID = dcu.SK_CustomerID
               AND dcu.EffectiveDate <= dd.DateValue
            JOIN DimAccount da
                ON fh.SK_AccountID = da.SK_AccountID
               AND da.EffectiveDate <= dd.DateValue
            JOIN DimBroker db
                ON da.SK_BrokerID = db.SK_BrokerID
            JOIN DimSecurity ds
                ON fh.SK_SecurityID = ds.SK_SecurityID
               AND ds.EffectiveDate <= dd.DateValue
            JOIN DimCompany dc
                ON fh.SK_CompanyID = dc.SK_CompanyID
               AND dc.EffectiveDate <= dd.DateValue
            """
        ).first()["joined_count"]

        if joined_count != expected_row_count:
            raise ValueError(
                f"FactHoldings referential/audit join count mismatch: "
                f"expected {expected_row_count}, got {joined_count}"
            )

        logger.info(
            "FactHoldings post-load checks passed: %d holdings rows",
            expected_row_count,
        )
