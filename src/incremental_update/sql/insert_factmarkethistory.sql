-- Spec 4.6.10.1: FactMarketHistory Incremental Update (Batch 2+).
-- Insert DailyMarket.txt records into FactMarketHistory using IsCurrent = TRUE
-- security/company surrogate keys, a 52-week lookback over all DimSecurity SCD2
-- versions, and prior 4-quarter EPS aggregated by natural key CompanyID.
WITH incoming_market AS (
    SELECT
        CAST(TRIM(dm.DM_DATE) AS DATE) AS dm_date,
        dd.SK_DateID,
        TRIM(dm.DM_S_SYMB) AS Symbol,
        CAST(TRIM(dm.DM_CLOSE) AS DECIMAL(8,2)) AS ClosePrice,
        CAST(TRIM(dm.DM_HIGH) AS DECIMAL(8,2)) AS DayHigh,
        CAST(TRIM(dm.DM_LOW) AS DECIMAL(8,2)) AS DayLow,
        CAST(TRIM(dm.DM_VOL) AS BIGINT) AS Volume
    FROM stg_DailyMarket dm
    JOIN DimDate dd
        ON CAST(TRIM(dm.DM_DATE) AS DATE) = dd.DateValue
    WHERE TRIM(dm.CDC_FLAG) = 'I'
),
batch_bounds AS (
    SELECT
        MIN(dm_date) - INTERVAL 1 YEAR AS min_lookback_date,
        MAX(dm_date) AS max_dm_date
    FROM incoming_market
),
prior_market AS (
    -- Match prior FactMarketHistory rows across all SCD Type 2 DimSecurity versions
    -- by natural key Symbol (Spec 4.6.10.1 Note).
    SELECT
        dd.DateValue AS dm_date,
        fmh.SK_DateID,
        ds_all.Symbol,
        fmh.DayHigh,
        fmh.DayLow
    FROM FactMarketHistory fmh
    JOIN DimDate dd
        ON fmh.SK_DateID = dd.SK_DateID
    JOIN DimSecurity ds_all
        ON fmh.SK_SecurityID = ds_all.SK_SecurityID
    CROSS JOIN batch_bounds bb
    WHERE dd.DateValue > bb.min_lookback_date
      AND dd.DateValue <= bb.max_dm_date
),
all_candidates AS (
    SELECT dm_date, SK_DateID, Symbol, DayHigh, DayLow FROM prior_market
    UNION ALL
    SELECT dm_date, SK_DateID, Symbol, DayHigh, DayLow FROM incoming_market
),
market_52w AS (
    -- Lookback window is (dm_date - 1 YEAR, dm_date]. Tie-break picks earliest SK_DateID.
    SELECT
        inc.dm_date,
        inc.SK_DateID,
        inc.Symbol,
        inc.ClosePrice,
        inc.DayHigh,
        inc.DayLow,
        inc.Volume,
        MAX(STRUCT(cand.DayHigh AS val, -cand.SK_DateID AS neg_sk)) AS high_52w,
        MIN(STRUCT(cand.DayLow AS val, cand.SK_DateID AS sk)) AS low_52w
    FROM incoming_market inc
    JOIN all_candidates cand
        ON inc.Symbol = cand.Symbol
       AND cand.dm_date > inc.dm_date - INTERVAL 1 YEAR
       AND cand.dm_date <= inc.dm_date
    GROUP BY
        inc.dm_date,
        inc.SK_DateID,
        inc.Symbol,
        inc.ClosePrice,
        inc.DayHigh,
        inc.DayLow,
        inc.Volume
),
company_eps_by_qtr AS (
    -- Aggregate over natural key CompanyID (SK_CompanyID may change across the 4 prior quarters).
    SELECT
        dc.CompanyID,
        ADD_MONTHS(f.FI_QTR_START_DATE, offset_months) AS TargetQtrStartDate,
        SUM(f.FI_BASIC_EPS) AS FourQtrEPS
    FROM Financial f
    JOIN DimCompany dc
        ON f.SK_CompanyID = dc.SK_CompanyID
    LATERAL VIEW EXPLODE(ARRAY(3, 6, 9, 12)) t AS offset_months
    WHERE f.FI_BASIC_EPS IS NOT NULL
    GROUP BY
        dc.CompanyID,
        ADD_MONTHS(f.FI_QTR_START_DATE, offset_months)
)
INSERT INTO FactMarketHistory (
    SK_SecurityID,
    SK_CompanyID,
    SK_DateID,
    PERatio,
    Yield,
    FiftyTwoWeekHigh,
    SK_FiftyTwoWeekHighDate,
    FiftyTwoWeekLow,
    SK_FiftyTwoWeekLowDate,
    ClosePrice,
    DayHigh,
    DayLow,
    Volume,
    BatchID
)
SELECT
    ds.SK_SecurityID,
    ds.SK_CompanyID,
    m.SK_DateID,
    CASE
        WHEN eps.FourQtrEPS IS NULL THEN CAST(NULL AS DECIMAL(10,2))
        -- Deliberate divide-by-zero guard (not a "no earnings" alert condition; required under ANSI mode).
        WHEN eps.FourQtrEPS = 0 THEN CAST(NULL AS DECIMAL(10,2))
        ELSE CAST(ROUND(m.ClosePrice / eps.FourQtrEPS, 2) AS DECIMAL(10,2))
    END AS PERatio,
    CAST(ROUND((CAST(ds.Dividend AS DECIMAL(18,6)) * 100) / m.ClosePrice, 2) AS DECIMAL(5,2)) AS Yield,
    m.high_52w.val AS FiftyTwoWeekHigh,
    -m.high_52w.neg_sk AS SK_FiftyTwoWeekHighDate,
    m.low_52w.val AS FiftyTwoWeekLow,
    m.low_52w.sk AS SK_FiftyTwoWeekLowDate,
    m.ClosePrice,
    m.DayHigh,
    m.DayLow,
    m.Volume,
    bm.BatchID
FROM market_52w m
CROSS JOIN stg_batch_meta bm
JOIN DimSecurity ds
    ON m.Symbol = ds.Symbol
   AND ds.IsCurrent = TRUE
JOIN DimCompany dc
    ON ds.SK_CompanyID = dc.SK_CompanyID
LEFT JOIN company_eps_by_qtr eps
    ON dc.CompanyID = eps.CompanyID
   AND TRUNC(m.dm_date, 'QUARTER') = eps.TargetQtrStartDate;

-- Spec 4.6.10.2: Log alerts to DImessages when no earnings records exist for a company
-- in the previous 4 quarters prior to DM_DATE for rows inserted in the current batch.
WITH company_qtrs_with_earnings AS (
    SELECT DISTINCT
        dc.CompanyID,
        ADD_MONTHS(f.FI_QTR_START_DATE, offset_months) AS TargetQtrStartDate
    FROM Financial f
    JOIN DimCompany dc
        ON f.SK_CompanyID = dc.SK_CompanyID
    LATERAL VIEW EXPLODE(ARRAY(3, 6, 9, 12)) t AS offset_months
    WHERE f.FI_BASIC_EPS IS NOT NULL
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
    'FactMarketHistory' AS MessageSource,
    'No earnings for company' AS MessageText,
    'Alert' AS MessageType,
    CONCAT('DM_S_SYMB = ', ds.Symbol) AS MessageData
FROM FactMarketHistory fmh
CROSS JOIN stg_batch_meta bm
JOIN DimSecurity ds
    ON fmh.SK_SecurityID = ds.SK_SecurityID
JOIN DimCompany dc
    ON ds.SK_CompanyID = dc.SK_CompanyID
JOIN DimDate dd
    ON fmh.SK_DateID = dd.SK_DateID
LEFT ANTI JOIN company_qtrs_with_earnings eq
    ON dc.CompanyID = eq.CompanyID
   AND TRUNC(dd.DateValue, 'QUARTER') = eq.TargetQtrStartDate
WHERE fmh.BatchID = bm.BatchID
  AND fmh.PERatio IS NULL;
