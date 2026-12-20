-- Spec 4.5.11: FactMarketHistory Historical Load (Batch 1).
WITH daily_market AS (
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
),
market_52w AS (
    -- Partition by natural key Symbol (SK_SecurityID may change across SCD Type 2 versions).
    -- Lookback window is (dm_date - 1 YEAR, dm_date], which spans 365 days (364 preceding)
    -- or 366 days (365 preceding) across Feb 29. Tie-break picks the earliest date.
    SELECT
        dm_date,
        SK_DateID,
        Symbol,
        ClosePrice,
        DayHigh,
        DayLow,
        Volume,
        CASE
            WHEN DATEDIFF(dm_date, dm_date - INTERVAL 1 YEAR) = 366
            THEN MAX(STRUCT(DayHigh AS val, -SK_DateID AS neg_sk)) OVER w365
            ELSE MAX(STRUCT(DayHigh AS val, -SK_DateID AS neg_sk)) OVER w364
        END AS high_52w,
        CASE
            WHEN DATEDIFF(dm_date, dm_date - INTERVAL 1 YEAR) = 366
            THEN MIN(STRUCT(DayLow AS val, SK_DateID AS sk)) OVER w365
            ELSE MIN(STRUCT(DayLow AS val, SK_DateID AS sk)) OVER w364
        END AS low_52w
    FROM daily_market
    WINDOW
        w364 AS (
            PARTITION BY Symbol
            ORDER BY DATEDIFF(dm_date, DATE '1970-01-01')
            RANGE BETWEEN 364 PRECEDING AND CURRENT ROW
        ),
        w365 AS (
            PARTITION BY Symbol
            ORDER BY DATEDIFF(dm_date, DATE '1970-01-01')
            RANGE BETWEEN 365 PRECEDING AND CURRENT ROW
        )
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
    1 AS BatchID
FROM market_52w m
JOIN DimSecurity ds
    ON m.Symbol = ds.Symbol
   AND m.dm_date >= ds.EffectiveDate
   AND m.dm_date < ds.EndDate
JOIN DimCompany dc
    ON ds.SK_CompanyID = dc.SK_CompanyID
LEFT JOIN company_eps_by_qtr eps
    ON dc.CompanyID = eps.CompanyID
   AND TRUNC(m.dm_date, 'QUARTER') = eps.TargetQtrStartDate;

-- Spec 4.5.11.3: Log alerts to DImessages when no earnings records exist for a company
-- in the previous 4 quarters prior to DM_DATE (distinct from a zero-EPS divide-by-zero guard).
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
    1 AS BatchID,
    'FactMarketHistory' AS MessageSource,
    'No earnings for company' AS MessageText,
    'Alert' AS MessageType,
    CONCAT('DM_S_SYMB = ', ds.Symbol) AS MessageData
FROM FactMarketHistory fmh
JOIN DimSecurity ds
    ON fmh.SK_SecurityID = ds.SK_SecurityID
JOIN DimCompany dc
    ON ds.SK_CompanyID = dc.SK_CompanyID
JOIN DimDate dd
    ON fmh.SK_DateID = dd.SK_DateID
LEFT ANTI JOIN company_qtrs_with_earnings eq
    ON dc.CompanyID = eq.CompanyID
   AND TRUNC(dd.DateValue, 'QUARTER') = eq.TargetQtrStartDate
WHERE fmh.BatchID = 1
  AND fmh.PERatio IS NULL;