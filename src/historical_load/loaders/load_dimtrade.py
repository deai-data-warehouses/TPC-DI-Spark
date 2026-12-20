import logging
from pathlib import Path

from pyspark.sql import SparkSession

from src.historical_load.utils import execute_sql_file, validate_table

logger = logging.getLogger(__name__)

EXPECTED_COLUMNS = [
    "TradeID",
    "SK_BrokerID",
    "SK_CreateDateID",
    "SK_CreateTimeID",
    "SK_CloseDateID",
    "SK_CloseTimeID",
    "Status",
    "Type",
    "CashFlag",
    "SK_SecurityID",
    "SK_CompanyID",
    "Quantity",
    "BidPrice",
    "SK_CustomerID",
    "SK_AccountID",
    "ExecutedBy",
    "TradePrice",
    "Fee",
    "Commission",
    "Tax",
    "BatchID",
]

NOT_NULL_COLUMNS = [
    "TradeID",
    "SK_CreateDateID",
    "SK_CreateTimeID",
    "Status",
    "Type",
    "CashFlag",
    "SK_SecurityID",
    "SK_CompanyID",
    "Quantity",
    "BidPrice",
    "SK_CustomerID",
    "SK_AccountID",
    "ExecutedBy",
    "BatchID",
]


def load_dimtrade(
    spark: SparkSession, settings, schema_path: str, insert_path: str
) -> None:
    """Load the DimTrade table and log invalid commission/fee alerts to DImessages."""
    if settings.run.debugging:
        expected_row_count = spark.table("stg_Trade").count()

    logger.info("Starting DimTrade load")

    execute_sql_file(
        spark=spark, sql_path=Path(schema_path) / "create_dimtrade.sql"
    )
    logger.info("DimTrade table created successfully")

    execute_sql_file(
        spark=spark, sql_path=Path(insert_path) / "insert_dimtrade.sql"
    )
    logger.info("DimTrade data and DImessages alerts inserted successfully")

    if settings.run.debugging:
        validate_table(
            spark=spark,
            table_name="DimTrade",
            expected_columns=EXPECTED_COLUMNS,
            expected_row_count=expected_row_count,
            not_null_columns=NOT_NULL_COLUMNS,
        )

        metrics = spark.sql(
            """
            SELECT
                COUNT(DISTINCT TradeID) AS distinct_trade_ids,
                SUM(CASE WHEN BatchID <> 1 THEN 1 ELSE 0 END) AS non_batch1_count,
                SUM(
                    CASE
                        WHEN Status NOT IN ('Canceled', 'Pending', 'Submitted', 'Active', 'Completed')
                        THEN 1 ELSE 0
                    END
                ) AS invalid_status_count,
                SUM(
                    CASE
                        WHEN Type NOT IN ('Market Buy', 'Market Sell', 'Stop Loss', 'Limit Sell', 'Limit Buy')
                        THEN 1 ELSE 0
                    END
                ) AS invalid_type_count,
                SUM(
                    CASE
                        WHEN (SK_CloseDateID IS NULL) <> (SK_CloseTimeID IS NULL)
                        THEN 1 ELSE 0
                    END
                ) AS unpaired_close_count,
                SUM(
                    CASE
                        WHEN SK_CloseDateID IS NOT NULL
                         AND (
                             SK_CloseDateID < SK_CreateDateID
                             OR (SK_CloseDateID = SK_CreateDateID AND SK_CloseTimeID < SK_CreateTimeID)
                         )
                        THEN 1 ELSE 0
                    END
                ) AS inverted_close_count,
                SUM(
                    CASE
                        WHEN BatchID = 1
                         AND Commission IS NOT NULL
                         AND TradePrice IS NOT NULL
                         AND Commission > TradePrice * CAST(Quantity AS DECIMAL(10,0))
                        THEN 1 ELSE 0
                    END
                ) AS expected_comm_alerts,
                SUM(
                    CASE
                        WHEN BatchID = 1
                         AND Fee IS NOT NULL
                         AND TradePrice IS NOT NULL
                         AND Fee > TradePrice * CAST(Quantity AS DECIMAL(10,0))
                        THEN 1 ELSE 0
                    END
                ) AS expected_fee_alerts
            FROM DimTrade
            """
        ).first()

        if metrics["distinct_trade_ids"] != expected_row_count:
            raise ValueError(
                f"DimTrade TradeID uniqueness check failed: "
                f"expected {expected_row_count}, got {metrics['distinct_trade_ids']}"
            )
        if metrics["non_batch1_count"] > 0:
            raise ValueError(
                f"DimTrade has {metrics['non_batch1_count']} rows with BatchID <> 1"
            )
        if metrics["invalid_status_count"] > 0:
            raise ValueError(
                f"DimTrade has {metrics['invalid_status_count']} rows with invalid Status"
            )
        if metrics["invalid_type_count"] > 0:
            raise ValueError(
                f"DimTrade has {metrics['invalid_type_count']} rows with invalid Type"
            )
        if metrics["unpaired_close_count"] > 0:
            raise ValueError(
                f"DimTrade has {metrics['unpaired_close_count']} rows with unpaired close date/time"
            )
        if metrics["inverted_close_count"] > 0:
            raise ValueError(
                f"DimTrade has {metrics['inverted_close_count']} rows where close timestamp precedes create timestamp"
            )

        expected_comm_alerts = metrics["expected_comm_alerts"] or 0
        actual_comm_alerts = (
            spark.table("DImessages")
            .filter(
                "BatchID = 1 "
                "AND MessageSource = 'DimTrade' "
                "AND MessageType = 'Alert' "
                "AND MessageText = 'Invalid trade commission'"
            )
            .count()
        )
        if actual_comm_alerts != expected_comm_alerts:
            raise ValueError(
                f"DImessages commission alert count mismatch for DimTrade: "
                f"expected {expected_comm_alerts}, got {actual_comm_alerts}"
            )

        expected_fee_alerts = metrics["expected_fee_alerts"] or 0
        actual_fee_alerts = (
            spark.table("DImessages")
            .filter(
                "BatchID = 1 "
                "AND MessageSource = 'DimTrade' "
                "AND MessageType = 'Alert' "
                "AND MessageText = 'Invalid trade fee'"
            )
            .count()
        )
        if actual_fee_alerts != expected_fee_alerts:
            raise ValueError(
                f"DImessages fee alert count mismatch for DimTrade: "
                f"expected {expected_fee_alerts}, got {actual_fee_alerts}"
            )

        ref_check = spark.sql(
            """
            SELECT
                COUNT(*) AS joined_count,
                SUM(
                    CASE
                        WHEN (dt.SK_CloseDateID IS NOT NULL AND cld.SK_DateID IS NULL)
                          OR (dt.SK_CloseTimeID IS NOT NULL AND clt.SK_TimeID IS NULL)
                        THEN 1
                        ELSE 0
                    END
                ) AS missing_close_keys
            FROM DimTrade dt
            JOIN DimDate cd
                ON dt.SK_CreateDateID = cd.SK_DateID
            JOIN DimTime ct
                ON dt.SK_CreateTimeID = ct.SK_TimeID
            JOIN DimSecurity ds
                ON dt.SK_SecurityID = ds.SK_SecurityID
               AND ds.EffectiveDate <= cd.DateValue
               AND cd.DateValue < ds.EndDate
            -- DimSecurity cascades DimCompany SCD2 updates, so both are active on cd.DateValue.
            JOIN DimCompany dc
                ON dt.SK_CompanyID = dc.SK_CompanyID
               AND dc.EffectiveDate <= cd.DateValue
               AND cd.DateValue < dc.EndDate
            JOIN DimAccount da
                ON dt.SK_AccountID = da.SK_AccountID
               AND da.EffectiveDate <= cd.DateValue
               AND cd.DateValue < da.EndDate
            JOIN DimCustomer dcu
                ON dt.SK_CustomerID = dcu.SK_CustomerID
               AND dcu.EffectiveDate <= cd.DateValue
               AND cd.DateValue < dcu.EndDate
            JOIN DimBroker db
                ON dt.SK_BrokerID = db.SK_BrokerID
               AND db.EffectiveDate <= cd.DateValue
               AND cd.DateValue < db.EndDate
            LEFT JOIN DimDate cld
                ON dt.SK_CloseDateID = cld.SK_DateID
            LEFT JOIN DimTime clt
                ON dt.SK_CloseTimeID = clt.SK_TimeID
            """
        ).first()

        if ref_check["joined_count"] != expected_row_count:
            raise ValueError(
                f"DimTrade referential/SCD2 join count mismatch: "
                f"expected {expected_row_count}, got {ref_check['joined_count']}"
            )
        if (ref_check["missing_close_keys"] or 0) > 0:
            raise ValueError(
                f"DimTrade has {ref_check['missing_close_keys']} rows "
                f"with SK_CloseDateID/SK_CloseTimeID missing from DimDate/DimTime"
            )

        logger.info(
            "DimTrade post-load checks passed: %d trades (%d commission alerts, %d fee alerts)",
            expected_row_count,
            actual_comm_alerts,
            actual_fee_alerts,
        )
