-- Spec 4.5.8.1 - 4.5.8.2: DimTrade Historical Load (Batch 1).
-- Combine Trade.txt and TradeHistory.txt by T_ID, resolve create/close timestamps
-- truncated to 1-second resolution, and look up surrogate keys using the earliest
-- TradeHistory timestamp for SCD Type 2 dimensions (DimSecurity, DimAccount).
WITH trade_parsed AS (
    SELECT
        CAST(TRIM(T_ID) AS BIGINT) AS TradeID,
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
trade_history_agg AS (
    SELECT
        t.TradeID,
        MIN(CAST(TRIM(th.TH_DTS) AS TIMESTAMP_NTZ)) AS earliest_ts,
        MAX(
            CASE
                WHEN (TRIM(th.TH_ST_ID) = 'SBMT' AND t.T_TT_ID IN ('TMB', 'TMS'))
                  OR TRIM(th.TH_ST_ID) = 'PNDG'
                THEN CAST(TRIM(th.TH_DTS) AS TIMESTAMP_NTZ)
            END
        ) AS create_ts,
        MAX(
            CASE
                WHEN TRIM(th.TH_ST_ID) IN ('CMPT', 'CNCL')
                THEN CAST(TRIM(th.TH_DTS) AS TIMESTAMP_NTZ)
            END
        ) AS close_ts
    FROM stg_TradeHistory th
    JOIN trade_parsed t
        ON CAST(TRIM(th.TH_T_ID) AS BIGINT) = t.TradeID
    GROUP BY t.TradeID
)
INSERT INTO DimTrade (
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
)
SELECT
    t.TradeID,
    da.SK_BrokerID,
    cd.SK_DateID AS SK_CreateDateID,
    ct.SK_TimeID AS SK_CreateTimeID,
    cld.SK_DateID AS SK_CloseDateID,
    clt.SK_TimeID AS SK_CloseTimeID,
    st.ST_NAME AS Status,
    tt.TT_NAME AS Type,
    t.CashFlag,
    ds.SK_SecurityID,
    ds.SK_CompanyID,
    t.Quantity,
    t.BidPrice,
    da.SK_CustomerID,
    da.SK_AccountID,
    t.ExecutedBy,
    t.TradePrice,
    t.Fee,
    t.Commission,
    t.Tax,
    1 AS BatchID
FROM trade_parsed t
JOIN trade_history_agg th
    ON t.TradeID = th.TradeID
JOIN StatusType st
    ON t.T_ST_ID = TRIM(st.ST_ID)
JOIN TradeType tt
    ON t.T_TT_ID = TRIM(tt.TT_ID)
JOIN DimDate cd
    ON CAST(th.create_ts AS DATE) = cd.DateValue
JOIN DimTime ct
    ON CONCAT(
        LPAD(CAST(HOUR(th.create_ts) AS STRING), 2, '0'), ':',
        LPAD(CAST(MINUTE(th.create_ts) AS STRING), 2, '0'), ':',
        LPAD(CAST(SECOND(th.create_ts) AS STRING), 2, '0')
    ) = ct.TimeValue
LEFT JOIN DimDate cld
    ON CAST(th.close_ts AS DATE) = cld.DateValue
LEFT JOIN DimTime clt
    ON CONCAT(
        LPAD(CAST(HOUR(th.close_ts) AS STRING), 2, '0'), ':',
        LPAD(CAST(MINUTE(th.close_ts) AS STRING), 2, '0'), ':',
        LPAD(CAST(SECOND(th.close_ts) AS STRING), 2, '0')
    ) = clt.TimeValue
JOIN DimSecurity ds
    ON t.T_S_SYMB = ds.Symbol
   AND CAST(th.earliest_ts AS DATE) >= ds.EffectiveDate
   AND CAST(th.earliest_ts AS DATE) < ds.EndDate
JOIN DimAccount da
    ON t.T_CA_ID = da.AccountID
   AND CAST(th.earliest_ts AS DATE) >= da.EffectiveDate
   AND CAST(th.earliest_ts AS DATE) < da.EndDate;

-- Spec 4.5.8.3: Log alerts to DImessages when Commission is not null and exceeds TradePrice * Quantity.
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
    1 AS BatchID,
    'DimTrade' AS MessageSource,
    'Invalid trade commission' AS MessageText,
    'Alert' AS MessageType,
    CONCAT('T_ID = ', TradeID, ', T_COMM = ', Commission) AS MessageData
FROM DimTrade
WHERE BatchID = 1
  AND Commission IS NOT NULL
  AND TradePrice IS NOT NULL
  AND Commission > TradePrice * CAST(Quantity AS DECIMAL(10,0));

-- Spec 4.5.8.4: Log alerts to DImessages when Fee is not null and exceeds TradePrice * Quantity.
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
    1 AS BatchID,
    'DimTrade' AS MessageSource,
    'Invalid trade fee' AS MessageText,
    'Alert' AS MessageType,
    CONCAT('T_ID = ', TradeID, ', T_CHRG = ', Fee) AS MessageData
FROM DimTrade
WHERE BatchID = 1
  AND Fee IS NOT NULL
  AND TradePrice IS NOT NULL
  AND Fee > TradePrice * CAST(Quantity AS DECIMAL(10,0));
