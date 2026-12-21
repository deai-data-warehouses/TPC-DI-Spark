import logging
from pathlib import Path

from pyspark.sql import SparkSession

from src.historical_load.loaders.load_dimtrade import (
    EXPECTED_COLUMNS,
    NOT_NULL_COLUMNS,
)
from src.historical_load.utils import execute_sql_file, validate_table

logger = logging.getLogger(__name__)

REQUIRED_TABLES = [
    "stg_Trade",
    "stg_batch_meta",
    "DimTrade",
    "DimAccount",
    "DimSecurity",
    "DimCompany",
    "DimCustomer",
    "DimBroker",
    "DimDate",
    "DimTime",
    "StatusType",
    "TradeType",
    "DImessages",
]


def _snapshot_pre_update_metrics(spark: SparkSession) -> dict:
    """Capture pre-update DimTrade and batch counts for post-load assertions."""
    batch_meta = spark.sql("SELECT BatchID, BatchDate FROM stg_batch_meta LIMIT 1").first()
    if batch_meta is None or batch_meta["BatchDate"] is None:
        raise ValueError(f"Invalid stg_batch_meta row: {batch_meta}")

    prev_row_count = spark.table("DimTrade").count()

    batch_stats = spark.sql(
        """
        WITH batch_latest AS (
            SELECT *
            FROM (
                SELECT
                    CAST(TRIM(T_ID) AS BIGINT) AS TradeID,
                    CAST(TRIM(T_QTY) AS INT) AS Quantity,
                    CAST(NULLIF(TRIM(T_TRADE_PRICE), '') AS DECIMAL(8,2)) AS TradePrice,
                    CAST(NULLIF(TRIM(T_COMM), '') AS DECIMAL(10,2)) AS Commission,
                    CAST(NULLIF(TRIM(T_CHRG), '') AS DECIMAL(10,2)) AS Fee,
                    ROW_NUMBER() OVER (
                        PARTITION BY CAST(TRIM(T_ID) AS BIGINT)
                        ORDER BY CAST(TRIM(CDC_DSN) AS BIGINT) DESC
                    ) AS rn
                FROM stg_Trade
            )
            WHERE rn = 1
        )
        SELECT
            COUNT(*) AS touched_trades,
            SUM(CASE WHEN dt.TradeID IS NULL THEN 1 ELSE 0 END) AS new_trades_count,
            SUM(CASE WHEN dt.TradeID IS NOT NULL THEN 1 ELSE 0 END) AS updated_trades_count,
            SUM(
                CASE
                    WHEN bl.Commission IS NOT NULL
                     AND bl.TradePrice IS NOT NULL
                     AND bl.Commission > bl.TradePrice * CAST(bl.Quantity AS DECIMAL(10,0))
                    THEN 1 ELSE 0
                END
            ) AS expected_comm_alerts,
            SUM(
                CASE
                    WHEN bl.Fee IS NOT NULL
                     AND bl.TradePrice IS NOT NULL
                     AND bl.Fee > bl.TradePrice * CAST(bl.Quantity AS DECIMAL(10,0))
                    THEN 1 ELSE 0
                END
            ) AS expected_fee_alerts
        FROM batch_latest bl
        LEFT JOIN (SELECT TradeID FROM DimTrade) dt
            ON bl.TradeID = dt.TradeID
        """
    ).first()

    return {
        "batch_id": int(batch_meta["BatchID"]),
        "batch_date": batch_meta["BatchDate"],
        "prev_row_count": prev_row_count,
        "new_trades_count": int(batch_stats["new_trades_count"] or 0),
        "updated_trades_count": int(batch_stats["updated_trades_count"] or 0),
        "expected_comm_alerts": int(batch_stats["expected_comm_alerts"] or 0),
        "expected_fee_alerts": int(batch_stats["expected_fee_alerts"] or 0),
    }


def _validate_post_update(spark: SparkSession, pre: dict) -> None:
    """Validate DimTrade schema, uniqueness, domain values, SCD2 FKs, and DImessages alerts."""
    batch_id = pre["batch_id"]
    expected_row_count = pre["prev_row_count"] + pre["new_trades_count"]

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
            ) AS inverted_close_count
        FROM DimTrade
        """
    ).first()

    if metrics["distinct_trade_ids"] != expected_row_count:
        raise ValueError(
            f"DimTrade TradeID uniqueness check failed: "
            f"expected {expected_row_count}, got {metrics['distinct_trade_ids']}"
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

    ref_check = spark.sql(
        """
        SELECT
            COUNT(*) AS joined_count,
            SUM(
                CASE
                    WHEN (dt.SK_CloseDateID IS NOT NULL AND cld.SK_DateID IS NULL)
                      OR (dt.SK_CloseTimeID IS NOT NULL AND clt.SK_TimeID IS NULL)
                    THEN 1 ELSE 0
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
           AND cd.DateValue <= ds.EndDate
        JOIN DimCompany dc
            ON dt.SK_CompanyID = dc.SK_CompanyID
           AND dc.EffectiveDate <= cd.DateValue
           AND cd.DateValue <= dc.EndDate
        JOIN DimAccount da
            ON dt.SK_AccountID = da.SK_AccountID
           AND da.EffectiveDate <= cd.DateValue
           AND cd.DateValue <= da.EndDate
        JOIN DimCustomer dcu
            ON dt.SK_CustomerID = dcu.SK_CustomerID
           AND dcu.EffectiveDate <= cd.DateValue
           AND cd.DateValue <= dcu.EndDate
        JOIN DimBroker db
            ON dt.SK_BrokerID = db.SK_BrokerID
           AND db.EffectiveDate <= cd.DateValue
           AND cd.DateValue <= db.EndDate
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

    actual_comm_alerts = (
        spark.table("DImessages")
        .filter(
            f"BatchID = {batch_id} "
            "AND MessageSource = 'DimTrade' "
            "AND MessageType = 'Alert' "
            "AND MessageText = 'Invalid trade commission'"
        )
        .count()
    )
    if actual_comm_alerts != pre["expected_comm_alerts"]:
        raise ValueError(
            f"DImessages commission alert count mismatch for Batch {batch_id}: "
            f"expected {pre['expected_comm_alerts']}, got {actual_comm_alerts}"
        )

    actual_fee_alerts = (
        spark.table("DImessages")
        .filter(
            f"BatchID = {batch_id} "
            "AND MessageSource = 'DimTrade' "
            "AND MessageType = 'Alert' "
            "AND MessageText = 'Invalid trade fee'"
        )
        .count()
    )
    if actual_fee_alerts != pre["expected_fee_alerts"]:
        raise ValueError(
            f"DImessages fee alert count mismatch for Batch {batch_id}: "
            f"expected {pre['expected_fee_alerts']}, got {actual_fee_alerts}"
        )

    logger.info(
        "DimTrade Batch %d update validated: +%d new trades, %d updated trades, total=%d rows, "
        "alerts=(%d commission, %d fee)",
        batch_id,
        pre["new_trades_count"],
        pre["updated_trades_count"],
        expected_row_count,
        actual_comm_alerts,
        actual_fee_alerts,
    )


def load_dimtrade(
    spark: SparkSession, settings, sql_path: str | Path
) -> None:
    """Merge stg_Trade into DimTrade and log invalid commission/fee alerts to DImessages."""
    for table_name in REQUIRED_TABLES:
        if not spark.catalog.tableExists(table_name):
            raise ValueError(f"Required table or view does not exist: {table_name}")

    pre = _snapshot_pre_update_metrics(spark) if settings.run.debugging else None

    logger.info("Updating DimTrade (incremental)")
    execute_sql_file(
        spark=spark,
        sql_path=Path(sql_path) / "update_dimtrade.sql",
    )

    if settings.run.debugging and pre is not None:
        _validate_post_update(spark, pre)
