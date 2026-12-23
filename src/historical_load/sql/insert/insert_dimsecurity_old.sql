WITH securities_with_lookups AS ( -- Get the natural CompanyID from DimCompany and Status from StatusType
    SELECT
        TRIM(sec.Symbol) AS Symbol,
        TRIM(sec.IssueType) AS Issue,
        st.ST_NAME AS Status,
        NULLIF(TRIM(sec.Name), '') AS Name,
        TRIM(sec.ExID) AS ExchangeID,
        dc.CompanyID,
        CAST(TRIM(sec.ShOut) AS BIGINT) AS SharesOutstanding,
        TO_DATE(TRIM(sec.FirstTradeDate), 'yyyyMMdd') AS FirstTrade,
        TO_DATE(TRIM(sec.FirstTradeExchg), 'yyyyMMdd') AS FirstTradeOnExchange,
        CAST(TRIM(sec.Dividend) AS DECIMAL(10,2)) AS Dividend,
        TO_TIMESTAMP(sec.PTS, 'yyyyMMdd-HHmmss') AS RecordPTS,
        TO_DATE(SUBSTRING(sec.PTS, 1, 8), 'yyyyMMdd') AS EffectiveDate
    FROM stg_finwire_sec sec
    JOIN DimCompany dc
        ON TO_DATE(SUBSTRING(sec.PTS, 1, 8), 'yyyyMMdd') >= dc.EffectiveDate
       AND TO_DATE(SUBSTRING(sec.PTS, 1, 8), 'yyyyMMdd') < dc.EndDate
       AND (
            ( -- Can be an ID, 10 digits
                TRIM(sec.CoNameOrCIK) RLIKE '^[0-9]{10}$'
                AND dc.CompanyID = TRY_CAST(TRIM(sec.CoNameOrCIK) AS BIGINT)
            )
            OR
            ( -- or a Name
                NOT (TRIM(sec.CoNameOrCIK) RLIKE '^[0-9]{10}$')
                AND dc.Name = TRIM(sec.CoNameOrCIK)
            )
       )
    JOIN StatusType st
        ON TRIM(sec.Status) = TRIM(st.ST_ID)
),
daily_securities AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY Symbol, EffectiveDate
            ORDER BY RecordPTS DESC
        ) AS rn_day
    FROM securities_with_lookups
),
deduplicated_securities AS ( -- In case the finwire source gives two records for same day,
    SELECT *                 -- which the documentation says may happen
    FROM daily_securities
    WHERE rn_day = 1
),
securities_with_previous_values AS ( 
    SELECT
        *,
        LAG(EffectiveDate) OVER w AS prev_EffectiveDate,
        LAG(Issue) OVER w AS prev_Issue,
        LAG(Status) OVER w AS prev_Status,
        LAG(Name) OVER w AS prev_Name,
        LAG(ExchangeID) OVER w AS prev_ExchangeID,
        LAG(CompanyID) OVER w AS prev_CompanyID,
        LAG(SharesOutstanding) OVER w AS prev_SharesOutstanding,
        LAG(FirstTrade) OVER w AS prev_FirstTrade,
        LAG(FirstTradeOnExchange) OVER w AS prev_FirstTradeOnExchange,
        LAG(Dividend) OVER w AS prev_Dividend
    FROM deduplicated_securities
    WINDOW w AS (
        PARTITION BY Symbol
        ORDER BY EffectiveDate, RecordPTS
    )
),
changed_securities AS ( -- see if anything changed to decide if new record
    SELECT
        Symbol,
        Issue,
        Status,
        Name,
        ExchangeID,
        CompanyID,
        SharesOutstanding,
        FirstTrade,
        FirstTradeOnExchange,
        Dividend,
        RecordPTS,
        EffectiveDate
    FROM securities_with_previous_values
    WHERE prev_EffectiveDate IS NULL
       OR NOT (
            Issue <=> prev_Issue -- <=> compares if equal, and also TRUE if both are NULL
            AND Status <=> prev_Status
            AND Name <=> prev_Name
            AND ExchangeID <=> prev_ExchangeID
            AND CompanyID <=> prev_CompanyID
            AND SharesOutstanding <=> prev_SharesOutstanding
            AND FirstTrade <=> prev_FirstTrade
            AND FirstTradeOnExchange <=> prev_FirstTradeOnExchange
            AND Dividend <=> prev_Dividend
       )
),
security_history AS ( -- Calculate when each changed security version should end
    SELECT
        Symbol,
        Issue,
        Status,
        Name,
        ExchangeID,
        CompanyID,
        SharesOutstanding,
        FirstTrade,
        FirstTradeOnExchange,
        Dividend,
        EffectiveDate AS SecEffectiveDate,
        COALESCE(
            LEAD(EffectiveDate) OVER (
                PARTITION BY Symbol
                ORDER BY EffectiveDate, RecordPTS
            ),
            DATE '9999-12-31'
        ) AS SecEndDate
    FROM changed_securities
),
cascaded_security_history AS ( -- Cascade DimCompany SCD2 updates to overlapping DimSecurity intervals
    SELECT
        sh.Symbol,
        sh.Issue,
        sh.Status,
        sh.Name,
        sh.ExchangeID,
        dc.SK_CompanyID,
        sh.SharesOutstanding,
        sh.FirstTrade,
        sh.FirstTradeOnExchange,
        sh.Dividend,
        LEAST(sh.SecEndDate, dc.EndDate) = DATE '9999-12-31' AS IsCurrent,
        GREATEST(sh.SecEffectiveDate, dc.EffectiveDate) AS EffectiveDate,
        LEAST(sh.SecEndDate, dc.EndDate) AS EndDate
    FROM security_history sh
    JOIN DimCompany dc
        ON sh.CompanyID = dc.CompanyID
       AND dc.EffectiveDate < sh.SecEndDate
       AND dc.EndDate > sh.SecEffectiveDate
)
INSERT INTO DimSecurity (
    SK_SecurityID,
    Symbol,
    Issue,
    Status,
    Name,
    ExchangeID,
    SK_CompanyID,
    SharesOutstanding,
    FirstTrade,
    FirstTradeOnExchange,
    Dividend,
    IsCurrent,
    BatchID,
    EffectiveDate,
    EndDate
)
SELECT
    CAST(ROW_NUMBER() OVER (
        ORDER BY Symbol, EffectiveDate
    ) AS BIGINT) AS SK_SecurityID,
    Symbol,
    Issue,
    Status, -- from join with StatusType
    Name,
    ExchangeID,
    SK_CompanyID,  -- foreign key from DimCompany
    SharesOutstanding,
    FirstTrade,
    FirstTradeOnExchange,
    Dividend,
    IsCurrent,
    1 AS BatchID,
    EffectiveDate,
    EndDate
FROM cascaded_security_history;
