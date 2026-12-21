-- Spec 4.6.7.1 - 4.6.7.4: DimTrade Incremental Update (Batch 2+).
-- Collapses multiple CDC events per TradeID within the batch (ordered by CDC_DSN),
-- inserts new trades with current DimSecurity/DimAccount SKs, and updates existing trades
-- while preserving SK_CreateDateID/SK_CreateTimeID and all dimension SKs.
MERGE INTO DimTrade AS target
USING (
    WITH batch_meta AS (
        SELECT BatchID, BatchDate
        FROM stg_batch_meta
        LIMIT 1
    ),
    trade_parsed AS (
        SELECT
            TRIM(CDC_FLAG) AS CDC_FLAG,
            CAST(TRIM(CDC_DSN) AS BIGINT) AS CDC_DSN,
            CAST(TRIM(T_ID) AS BIGINT) AS TradeID,
            CAST(TRIM(T_DTS) AS TIMESTAMP_NTZ) AS T_TS,
            TRIM(T_ST_ID) AS T_ST_ID,
            TRIM(T_TT_ID) AS T_TT_ID,
            CASE
                WHEN TRIM(T_IS_CASH) = '1' THEN TRUE
                WHEN TRIM(T_IS_CASH) = '0' THEN FALSE
            END AS CashFlag,
            TRIM(T_S_SYMB) AS T_S_SYMB,
            CAST(TRIM(T_QTY) AS INT) AS Quantity,
            CAST(TRIM(T_BID_PRICE) AS DECIMAL(8,2)) AS BidPrice,
            CAST(TRIM(T_CA_ID) AS BIGINT) AS T_CA_ID,
            TRIM(T_EXEC_NAME) AS ExecutedBy,
            CAST(NULLIF(TRIM(T_TRADE_PRICE), '') AS DECIMAL(8,2)) AS TradePrice,
            CAST(NULLIF(TRIM(T_CHRG), '') AS DECIMAL(10,2)) AS Fee,
            CAST(NULLIF(TRIM(T_COMM), '') AS DECIMAL(10,2)) AS Commission,
            CAST(NULLIF(TRIM(T_TAX), '') AS DECIMAL(10,2)) AS Tax
        FROM stg_Trade
    ),
    trade_timestamps AS (
        SELECT
            TradeID,
            MIN(CASE WHEN CDC_FLAG = 'I' THEN T_TS END) AS create_ts,
            MAX(CASE WHEN T_ST_ID IN ('CMPT', 'CNCL') THEN T_TS END) AS close_ts
        FROM trade_parsed
        GROUP BY TradeID
    ),
    trade_latest AS (
        SELECT *
        FROM (
            SELECT
                *,
                ROW_NUMBER() OVER (
                    PARTITION BY TradeID
                    ORDER BY CDC_DSN DESC
                ) AS rn_trade
            FROM trade_parsed
        )
        WHERE rn_trade = 1
    ),
    staged_trades AS (
        SELECT
            l.TradeID,
            da.SK_BrokerID,
            cd.SK_DateID AS SK_CreateDateID,
            ct.SK_TimeID AS SK_CreateTimeID,
            cld.SK_DateID AS SK_CloseDateID,
            clt.SK_TimeID AS SK_CloseTimeID,
            st.ST_NAME AS Status,
            tt.TT_NAME AS Type,
            l.CashFlag,
            ds.SK_SecurityID,
            ds.SK_CompanyID,
            l.Quantity,
            l.BidPrice,
            da.SK_CustomerID,
            da.SK_AccountID,
            l.ExecutedBy,
            l.TradePrice,
            l.Fee,
            l.Commission,
            l.Tax,
            bm.BatchID
        FROM trade_latest l
        JOIN trade_timestamps ts
            ON l.TradeID = ts.TradeID
        CROSS JOIN batch_meta bm
        JOIN StatusType st
            ON l.T_ST_ID = TRIM(st.ST_ID)
        JOIN TradeType tt
            ON l.T_TT_ID = TRIM(tt.TT_ID)
        JOIN DimSecurity ds
            ON l.T_S_SYMB = ds.Symbol
           AND ds.IsCurrent = TRUE
        JOIN DimAccount da
            ON l.T_CA_ID = da.AccountID
           AND da.IsCurrent = TRUE
        LEFT JOIN DimDate cd
            ON CAST(ts.create_ts AS DATE) = cd.DateValue
        LEFT JOIN DimTime ct
            ON CONCAT(
                LPAD(CAST(HOUR(ts.create_ts) AS STRING), 2, '0'), ':',
                LPAD(CAST(MINUTE(ts.create_ts) AS STRING), 2, '0'), ':',
                LPAD(CAST(SECOND(ts.create_ts) AS STRING), 2, '0')
            ) = ct.TimeValue
        LEFT JOIN DimDate cld
            ON CAST(ts.close_ts AS DATE) = cld.DateValue
        LEFT JOIN DimTime clt
            ON CONCAT(
                LPAD(CAST(HOUR(ts.close_ts) AS STRING), 2, '0'), ':',
                LPAD(CAST(MINUTE(ts.close_ts) AS STRING), 2, '0'), ':',
                LPAD(CAST(SECOND(ts.close_ts) AS STRING), 2, '0')
            ) = clt.TimeValue
    )
    SELECT * FROM staged_trades
) AS source
ON target.TradeID = source.TradeID
WHEN MATCHED THEN UPDATE SET
    target.SK_CloseDateID = COALESCE(source.SK_CloseDateID, target.SK_CloseDateID),
    target.SK_CloseTimeID = COALESCE(source.SK_CloseTimeID, target.SK_CloseTimeID),
    target.Status = source.Status,
    target.Type = source.Type,
    target.CashFlag = source.CashFlag,
    target.Quantity = source.Quantity,
    target.BidPrice = source.BidPrice,
    target.ExecutedBy = source.ExecutedBy,
    target.TradePrice = source.TradePrice,
    target.Fee = source.Fee,
    target.Commission = source.Commission,
    target.Tax = source.Tax,
    target.BatchID = source.BatchID
WHEN NOT MATCHED THEN INSERT (
    TradeID,
    SK_BrokerID,
    SK_CreateDateID,
    SK_CreateTimeID,
    SK_CloseDateID,
    SK_CloseTimeID,
    Status,
    Type,
    CashFlag,
    SK_SecurityID,
    SK_CompanyID,
    Quantity,
    BidPrice,
    SK_CustomerID,
    SK_AccountID,
    ExecutedBy,
    TradePrice,
    Fee,
    Commission,
    Tax,
    BatchID
) VALUES (
    source.TradeID,
    source.SK_BrokerID,
    source.SK_CreateDateID,
    source.SK_CreateTimeID,
    source.SK_CloseDateID,
    source.SK_CloseTimeID,
    source.Status,
    source.Type,
    source.CashFlag,
    source.SK_SecurityID,
    source.SK_CompanyID,
    source.Quantity,
    source.BidPrice,
    source.SK_CustomerID,
    source.SK_AccountID,
    source.ExecutedBy,
    source.TradePrice,
    source.Fee,
    source.Commission,
    source.Tax,
    source.BatchID
);

-- Spec 4.6.7.3: Log alerts to DImessages when Commission is not null and exceeds TradePrice * Quantity.
WITH batch_latest_trades AS (
    SELECT *
    FROM (
        SELECT
            CAST(TRIM(T_ID) AS BIGINT) AS TradeID,
            CAST(TRIM(T_QTY) AS INT) AS Quantity,
            CAST(NULLIF(TRIM(T_TRADE_PRICE), '') AS DECIMAL(8,2)) AS TradePrice,
            CAST(NULLIF(TRIM(T_COMM), '') AS DECIMAL(10,2)) AS Commission,
            ROW_NUMBER() OVER (
                PARTITION BY CAST(TRIM(T_ID) AS BIGINT)
                ORDER BY CAST(TRIM(CDC_DSN) AS BIGINT) DESC
            ) AS rn
        FROM stg_Trade
    )
    WHERE rn = 1
)
INSERT INTO DImessages (
    MessageDateAndTime,
    BatchID,
    MessageSource,
    MessageText,
    MessageType,
    MessageData
)
SELECT
    CURRENT_TIMESTAMP() AS MessageDateAndTime,
    bm.BatchID,
    'DimTrade' AS MessageSource,
    'Invalid trade commission' AS MessageText,
    'Alert' AS MessageType,
    CONCAT('T_ID = ', TradeID, ', T_COMM = ', Commission) AS MessageData
FROM batch_latest_trades
CROSS JOIN (
    SELECT BatchID
    FROM stg_batch_meta
    LIMIT 1
) bm
WHERE Commission IS NOT NULL
  AND TradePrice IS NOT NULL
  AND Commission > TradePrice * CAST(Quantity AS DECIMAL(10,0));

-- Spec 4.6.7.4: Log alerts to DImessages when Fee is not null and exceeds TradePrice * Quantity.
WITH batch_latest_trades AS (
    SELECT *
    FROM (
        SELECT
            CAST(TRIM(T_ID) AS BIGINT) AS TradeID,
            CAST(TRIM(T_QTY) AS INT) AS Quantity,
            CAST(NULLIF(TRIM(T_TRADE_PRICE), '') AS DECIMAL(8,2)) AS TradePrice,
            CAST(NULLIF(TRIM(T_CHRG), '') AS DECIMAL(10,2)) AS Fee,
            ROW_NUMBER() OVER (
                PARTITION BY CAST(TRIM(T_ID) AS BIGINT)
                ORDER BY CAST(TRIM(CDC_DSN) AS BIGINT) DESC
            ) AS rn
        FROM stg_Trade
    )
    WHERE rn = 1
)
INSERT INTO DImessages (
    MessageDateAndTime,
    BatchID,
    MessageSource,
    MessageText,
    MessageType,
    MessageData
)
SELECT
    CURRENT_TIMESTAMP() AS MessageDateAndTime,
    bm.BatchID,
    'DimTrade' AS MessageSource,
    'Invalid trade fee' AS MessageText,
    'Alert' AS MessageType,
    CONCAT('T_ID = ', TradeID, ', T_CHRG = ', Fee) AS MessageData
FROM batch_latest_trades
CROSS JOIN (
    SELECT BatchID
    FROM stg_batch_meta
    LIMIT 1
) bm
WHERE Fee IS NOT NULL
  AND TradePrice IS NOT NULL
  AND Fee > TradePrice * CAST(Quantity AS DECIMAL(10,0));
