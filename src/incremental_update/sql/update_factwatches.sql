-- Spec 4.6.11.1 - 4.6.11.4: FactWatches Incremental Update (Batch 2+).
-- 1. Close prior-batch open watches (SK_DateID_DateRemoved IS NULL) for CNCL events
-- not preceded by an ACTV in the same batch, matching by natural keys (CustomerID, Symbol)
-- across all SCD Type 2 versions of DimCustomer and DimSecurity.
MERGE INTO FactWatches AS target
USING (
    WITH batch_meta AS (
        SELECT BatchID
        FROM stg_batch_meta
        LIMIT 1
    ),
    watch_events AS (
        SELECT
            CAST(TRIM(CDC_DSN) AS BIGINT) AS CDC_DSN,
            CAST(TRIM(W_C_ID) AS BIGINT) AS W_C_ID,
            TRIM(W_S_SYMB) AS W_S_SYMB,
            CAST(CAST(TRIM(W_DTS) AS TIMESTAMP_NTZ) AS DATE) AS W_DATE,
            TRIM(W_ACTION) AS W_ACTION
        FROM stg_WatchHistory
    ),
    watch_sequenced AS (
        SELECT
            W_C_ID,
            W_S_SYMB,
            W_DATE,
            W_ACTION,
            LAG(W_ACTION) OVER (
                PARTITION BY W_C_ID, W_S_SYMB
                ORDER BY CDC_DSN ASC
            ) AS prev_action
        FROM watch_events
    ),
    prior_cancels AS (
        SELECT
            W_C_ID,
            W_S_SYMB,
            W_DATE
        FROM watch_sequenced
        WHERE W_ACTION = 'CNCL'
          AND (prev_action IS NULL OR prev_action <> 'ACTV')
    )
    SELECT
        fw.SK_CustomerID,
        fw.SK_SecurityID,
        fw.SK_DateID_DatePlaced,
        dr.SK_DateID AS SK_DateID_DateRemoved,
        bm.BatchID
    FROM FactWatches fw
    JOIN DimCustomer dc
        ON fw.SK_CustomerID = dc.SK_CustomerID
    JOIN DimSecurity ds
        ON fw.SK_SecurityID = ds.SK_SecurityID
    JOIN prior_cancels pc
        ON dc.CustomerID = pc.W_C_ID
       AND ds.Symbol = pc.W_S_SYMB
    JOIN DimDate dr
        ON pc.W_DATE = dr.DateValue
    CROSS JOIN batch_meta bm
    WHERE fw.SK_DateID_DateRemoved IS NULL
) AS source
ON target.SK_CustomerID = source.SK_CustomerID
AND target.SK_SecurityID = source.SK_SecurityID
AND target.SK_DateID_DatePlaced = source.SK_DateID_DatePlaced
AND target.SK_DateID_DateRemoved IS NULL
WHEN MATCHED THEN UPDATE SET
    target.SK_DateID_DateRemoved = source.SK_DateID_DateRemoved,
    target.BatchID = source.BatchID;

-- 2. Insert new ACTV watch placements (including any same-batch ACTV -> CNCL pairs)
-- using current DimCustomer and DimSecurity surrogate keys.
WITH batch_meta AS (
    SELECT BatchID
    FROM stg_batch_meta
    LIMIT 1
),
watch_events AS (
    SELECT
        CAST(TRIM(CDC_DSN) AS BIGINT) AS CDC_DSN,
        CAST(TRIM(W_C_ID) AS BIGINT) AS W_C_ID,
        TRIM(W_S_SYMB) AS W_S_SYMB,
        CAST(CAST(TRIM(W_DTS) AS TIMESTAMP_NTZ) AS DATE) AS W_DATE,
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
        ORDER BY CDC_DSN ASC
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
    bm.BatchID
FROM watch_pairs wp
CROSS JOIN batch_meta bm
JOIN DimCustomer dc
    ON wp.W_C_ID = dc.CustomerID
   AND dc.IsCurrent = TRUE
JOIN DimSecurity ds
    ON wp.W_S_SYMB = ds.Symbol
   AND ds.IsCurrent = TRUE
JOIN DimDate dp
    ON wp.DatePlaced = dp.DateValue
LEFT JOIN DimDate dr
    ON wp.DateRemoved = dr.DateValue;
