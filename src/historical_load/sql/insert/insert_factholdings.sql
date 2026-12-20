-- Spec 4.5.10.1 - 4.5.10.2: FactHoldings Historical Load (Batch 1).
-- Join HoldingHistory.txt with DimTrade on HH_T_ID = DimTrade.TradeID to populate
-- surrogate keys, closing date/time, and trade price for each holding snapshot.
INSERT INTO FactHoldings (
    TradeID,
    CurrentTradeID,
    SK_CustomerID,
    SK_AccountID,
    SK_SecurityID,
    SK_CompanyID,
    SK_DateID,
    SK_TimeID,
    CurrentPrice,
    CurrentHolding,
    BatchID
)
SELECT
    CAST(TRIM(hh.HH_H_T_ID) AS BIGINT) AS TradeID,
    CAST(TRIM(hh.HH_T_ID) AS BIGINT) AS CurrentTradeID,
    dt.SK_CustomerID,
    dt.SK_AccountID,
    dt.SK_SecurityID,
    dt.SK_CompanyID,
    dt.SK_CloseDateID AS SK_DateID,
    dt.SK_CloseTimeID AS SK_TimeID,
    dt.TradePrice AS CurrentPrice,
    CAST(TRIM(hh.HH_AFTER_QTY) AS INT) AS CurrentHolding,
    1 AS BatchID
FROM stg_HoldingHistory hh
JOIN DimTrade dt
    ON CAST(TRIM(hh.HH_T_ID) AS BIGINT) = dt.TradeID;
