-- Spec 4.6.8.1 - 4.6.8.3: FactCashBalances Incremental Update (Batch 2+).
-- Aggregate daily net cash transactions per AccountID, add to the latest prior
-- Cash balance across all DimAccount SCD Type 2 surrogate keys for that AccountID,
-- and insert one row per active account with BatchDate's SK_DateID.
WITH batch_meta AS (
    SELECT
        bm.BatchID,
        d.SK_DateID AS SK_BatchDateID
    FROM stg_batch_meta bm
    JOIN DimDate d
        ON bm.BatchDate = d.DateValue
    LIMIT 1
),
daily_cash AS (
    SELECT
        CAST(TRIM(CT_CA_ID) AS BIGINT) AS AccountID,
        CAST(SUM(CAST(TRIM(CT_AMT) AS DECIMAL(15,2))) AS DECIMAL(15,2)) AS daily_net_cash
    FROM stg_CashTransaction
    GROUP BY CAST(TRIM(CT_CA_ID) AS BIGINT)
),
prior_cash AS (
    SELECT
        AccountID,
        Cash AS prior_balance
    -- prior_cash: último saldo conocido de cada cuenta antes de este batch.
    -- DimAccount ya se actualizó en este batch: si la cuenta tuvo una versión
    -- nueva, su SK_AccountID vigente todavía no tiene filas en FactCashBalances
    -- (los saldos anteriores apuntan a SKs de versiones viejas). Buscar por la
    -- SK vigente no encontraría nada y el saldo arrancaría de 0. Por eso se
    -- traduce cada fila a su AccountID uniendo con cualquier versión de
    -- DimAccount (sin filtrar IsCurrent) y se toma la más reciente por
    -- AccountID.
    FROM (
        SELECT
            da.AccountID,
            fcb.Cash,
            ROW_NUMBER() OVER (
                PARTITION BY da.AccountID
                ORDER BY fcb.SK_DateID DESC
            ) AS rn
        FROM FactCashBalances fcb
        JOIN DimAccount da
            ON fcb.SK_AccountID = da.SK_AccountID
    )
    WHERE rn = 1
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
    bm.SK_BatchDateID AS SK_DateID,
    CAST(
        COALESCE(pc.prior_balance, CAST(0 AS DECIMAL(15,2))) + dc.daily_net_cash
        AS DECIMAL(15,2)
    ) AS Cash,
    bm.BatchID
FROM daily_cash dc
CROSS JOIN batch_meta bm
JOIN DimAccount da
    ON dc.AccountID = da.AccountID
   AND da.IsCurrent = TRUE
LEFT JOIN prior_cash pc
    ON dc.AccountID = pc.AccountID;
