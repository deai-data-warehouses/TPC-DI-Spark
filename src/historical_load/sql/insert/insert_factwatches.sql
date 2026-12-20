-- Spec 4.5.12.1 - 4.5.12.4: FactWatches Historical Load (Batch 1).
-- Pair each ACTV watch placement with any subsequent CNCL removal on the natural
-- keys (W_C_ID, W_S_SYMB), preserving the customer and security surrogate keys
-- that were current at the time of placement (W_DTS of ACTV).
WITH watch_events AS (
    SELECT
        CAST(TRIM(W_C_ID) AS BIGINT) AS W_C_ID,
        TRIM(W_S_SYMB) AS W_S_SYMB,
        TO_TIMESTAMP(TRIM(W_DTS)) AS W_TS,
        CAST(TO_TIMESTAMP(TRIM(W_DTS)) AS DATE) AS W_DATE,
        TRIM(W_ACTION) AS W_ACTION
    FROM stg_WatchHistory
),
watch_sequenced AS (
    SELECT
        W_C_ID,
        W_S_SYMB,
        W_DATE,
        W_ACTION,
        LEAD(W_ACTION) OVER w AS next_action,
        LEAD(W_DATE) OVER w AS next_date
    FROM watch_events
    WINDOW w AS (
        PARTITION BY W_C_ID, W_S_SYMB
        ORDER BY W_TS, CASE WHEN W_ACTION = 'ACTV' THEN 0 ELSE 1 END
    )
),
watch_pairs AS (
    SELECT
        W_C_ID,
        W_S_SYMB,
        W_DATE AS DatePlaced,
        CASE
            WHEN next_action = 'CNCL' THEN next_date
            ELSE NULL
        END AS DateRemoved
    FROM watch_sequenced
    WHERE W_ACTION = 'ACTV'
)
INSERT INTO FactWatches (
    SK_CustomerID,
    SK_SecurityID,
    SK_DateID_DatePlaced,
    SK_DateID_DateRemoved,
    BatchID
)
SELECT
    dc.SK_CustomerID,
    ds.SK_SecurityID,
    dp.SK_DateID AS SK_DateID_DatePlaced,
    dr.SK_DateID AS SK_DateID_DateRemoved,
    1 AS BatchID
FROM watch_pairs wp
JOIN DimCustomer dc
    ON wp.W_C_ID = dc.CustomerID
   AND wp.DatePlaced >= dc.EffectiveDate
   AND wp.DatePlaced < dc.EndDate
JOIN DimSecurity ds
    ON wp.W_S_SYMB = ds.Symbol
   AND wp.DatePlaced >= ds.EffectiveDate
   AND wp.DatePlaced < ds.EndDate
JOIN DimDate dp
    ON wp.DatePlaced = dp.DateValue
LEFT JOIN DimDate dr
    ON wp.DateRemoved = dr.DateValue;
