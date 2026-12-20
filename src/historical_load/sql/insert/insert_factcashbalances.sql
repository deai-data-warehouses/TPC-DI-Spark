-- Spec 4.5.9.1 - 4.5.9.2: FactCashBalances Historical Load (Batch 1).
-- Aggregate daily net cash transactions per account and compute the cumulative
-- balance partitioned by the natural key AccountID so totals carry across
-- DimAccount SCD Type 2 surrogate key changes.
WITH daily_cash AS (
    SELECT
        CAST(TRIM(CT_CA_ID) AS BIGINT) AS AccountID,
        CAST(CAST(TRIM(CT_DTS) AS TIMESTAMP_NTZ) AS DATE) AS tx_date,
        SUM(CAST(TRIM(CT_AMT) AS DECIMAL(15,2))) AS daily_net_cash
    FROM stg_CashTransaction
    GROUP BY
        CAST(TRIM(CT_CA_ID) AS BIGINT),
        CAST(CAST(TRIM(CT_DTS) AS TIMESTAMP_NTZ) AS DATE)
),
cumulative_cash AS (
    SELECT
        AccountID,
        tx_date,
        CAST(
            SUM(daily_net_cash) OVER (
                PARTITION BY AccountID
                ORDER BY tx_date
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ) AS DECIMAL(15,2)
        ) AS Cash
    FROM daily_cash
)
INSERT INTO FactCashBalances (
    SK_CustomerID,
    SK_AccountID,
    SK_DateID,
    Cash,
    BatchID
)
SELECT
    da.SK_CustomerID,
    da.SK_AccountID,
    dd.SK_DateID,
    cc.Cash,
    1 AS BatchID
FROM cumulative_cash cc
JOIN DimAccount da
    ON cc.AccountID = da.AccountID
   AND cc.tx_date >= da.EffectiveDate
   AND cc.tx_date < da.EndDate
JOIN DimDate dd
    ON cc.tx_date = dd.DateValue;
