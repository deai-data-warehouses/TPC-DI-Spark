WITH daily_cmp AS (
    -- Spec 4.4.1.5: Daily granularity; keep the latest record per company per day.
    SELECT
        CAST(TRIM(cmp.CIK) AS BIGINT) AS CompanyID,
        cmp.PTS,
        TO_DATE(SUBSTRING(cmp.PTS, 1, 8), 'yyyyMMdd') AS EffectiveDate,
        TRIM(cmp.Status) AS StatusID,
        NULLIF(TRIM(cmp.CompanyName), '') AS Name,
        TRIM(cmp.IndustryID) AS IndustryID,
        NULLIF(TRIM(cmp.SPrating), '') AS RawSPrating,
        NULLIF(TRIM(cmp.CEOname), '') AS CEO,
        NULLIF(TRIM(cmp.AddrLine1), '') AS AddressLine1,
        NULLIF(TRIM(cmp.AddrLine2), '') AS AddressLine2,
        NULLIF(TRIM(cmp.PostalCode), '') AS PostalCode,
        NULLIF(TRIM(cmp.City), '') AS City,
        NULLIF(TRIM(cmp.StateProvince), '') AS StateProv,
        NULLIF(TRIM(cmp.Country), '') AS Country,
        NULLIF(TRIM(cmp.Description), '') AS Description,
        TO_DATE(NULLIF(TRIM(cmp.FoundingDate), ''), 'yyyyMMdd') AS FoundingDate,
        ROW_NUMBER() OVER (
            PARTITION BY CAST(TRIM(cmp.CIK) AS BIGINT), TO_DATE(SUBSTRING(cmp.PTS, 1, 8), 'yyyyMMdd')
            ORDER BY cmp.PTS DESC
        ) AS rn_day
    FROM stg_finwire_cmp cmp
),

dedup_cmp AS (
    SELECT *
    FROM daily_cmp
    WHERE rn_day = 1
),

with_prev AS (
    SELECT
        *,
        LAG(CompanyID) OVER w AS prev_CompanyID,
        LAG(StatusID) OVER w AS prev_StatusID,
        LAG(Name) OVER w AS prev_Name,
        LAG(IndustryID) OVER w AS prev_IndustryID,
        LAG(RawSPrating) OVER w AS prev_RawSPrating,
        LAG(CEO) OVER w AS prev_CEO,
        LAG(AddressLine1) OVER w AS prev_AddressLine1,
        LAG(AddressLine2) OVER w AS prev_AddressLine2,
        LAG(PostalCode) OVER w AS prev_PostalCode,
        LAG(City) OVER w AS prev_City,
        LAG(StateProv) OVER w AS prev_StateProv,
        LAG(Country) OVER w AS prev_Country,
        LAG(Description) OVER w AS prev_Description,
        LAG(FoundingDate) OVER w AS prev_FoundingDate
    FROM dedup_cmp
    WINDOW w AS (PARTITION BY CompanyID ORDER BY EffectiveDate, PTS)
),

changed_cmp AS (
    -- Spec 4.5.3.1: Unchanged consecutive CMP records are not recorded.
    SELECT
        CompanyID,
        PTS,
        EffectiveDate,
        StatusID,
        Name,
        IndustryID,
        RawSPrating,
        CEO,
        AddressLine1,
        AddressLine2,
        PostalCode,
        City,
        StateProv,
        Country,
        Description,
        FoundingDate
    FROM with_prev
    WHERE
        prev_CompanyID IS NULL
        OR NOT (
            StatusID <=> prev_StatusID
            AND Name <=> prev_Name
            AND IndustryID <=> prev_IndustryID
            AND RawSPrating <=> prev_RawSPrating
            AND CEO <=> prev_CEO
            AND AddressLine1 <=> prev_AddressLine1
            AND AddressLine2 <=> prev_AddressLine2
            AND PostalCode <=> prev_PostalCode
            AND City <=> prev_City
            AND StateProv <=> prev_StateProv
            AND Country <=> prev_Country
            AND Description <=> prev_Description
            AND FoundingDate <=> prev_FoundingDate
        )
),

cmp_history AS (
    SELECT
        *,
        LEAD(EffectiveDate) OVER (
            PARTITION BY CompanyID
            ORDER BY EffectiveDate, PTS
        ) AS next_effective_date
    FROM changed_cmp
)

INSERT INTO DimCompany (
    SK_CompanyID,
    CompanyID,
    Status,
    Name,
    Industry,
    SPrating,
    isLowGrade,
    CEO,
    AddressLine1,
    AddressLine2,
    PostalCode,
    City,
    StateProv,
    Country,
    Description,
    FoundingDate,
    IsCurrent,
    BatchID,
    EffectiveDate,
    EndDate
)

SELECT
    -- Surrogate key
    ROW_NUMBER() OVER (
        ORDER BY cmp.CompanyID, cmp.EffectiveDate, cmp.PTS
    ) AS SK_CompanyID,

    -- Company identifier
    cmp.CompanyID,

    -- Status lookup
    st.ST_NAME AS Status,

    -- Company information
    cmp.Name,
    ind.IN_NAME AS Industry,

    CASE
        WHEN cmp.RawSPrating IN (
            'AAA', 'AA', 'AA+', 'AA-',
            'A', 'A+', 'A-',
            'BBB', 'BBB+', 'BBB-',
            'BB', 'BB+', 'BB-',
            'B', 'B+', 'B-',
            'CCC', 'CCC+', 'CCC-',
            'CC', 'C', 'D'
        ) THEN cmp.RawSPrating
        ELSE CAST(NULL AS STRING)
    END AS SPrating,

    CASE
        WHEN cmp.RawSPrating IN (
            'AAA', 'AA', 'AA+', 'AA-',
            'A', 'A+', 'A-',
            'BBB', 'BBB+', 'BBB-'
        ) THEN FALSE
        WHEN cmp.RawSPrating IN (
            'BB', 'BB+', 'BB-',
            'B', 'B+', 'B-',
            'CCC', 'CCC+', 'CCC-',
            'CC', 'C', 'D'
        ) THEN TRUE
        ELSE CAST(NULL AS BOOLEAN)
    END AS isLowGrade,

    cmp.CEO,

    -- Company address
    cmp.AddressLine1,
    cmp.AddressLine2,
    cmp.PostalCode,
    cmp.City,
    cmp.StateProv,
    cmp.Country,

    -- Additional company information
    cmp.Description,
    cmp.FoundingDate,

    -- History tracking
    CASE
        WHEN cmp.next_effective_date IS NULL THEN TRUE
        ELSE FALSE
    END AS IsCurrent,

    1 AS BatchID,

    cmp.EffectiveDate,

    COALESCE(
        cmp.next_effective_date,
        DATE '9999-12-31'
    ) AS EndDate

FROM cmp_history cmp

LEFT JOIN StatusType st
    ON cmp.StatusID = TRIM(st.ST_ID)

LEFT JOIN Industry ind
    ON cmp.IndustryID = TRIM(ind.IN_ID);

-- Spec 4.5.3.3: Log invalid SPrating alerts from FINWIRE CMP records to DImessages.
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
    'DimCompany' AS MessageSource,
    'Invalid SPRating' AS MessageText,
    'Alert' AS MessageType,
    CONCAT('CO_ID = ', CAST(TRIM(CIK) AS BIGINT), ', CO_SP_RATE = ', COALESCE(TRIM(SPrating), '')) AS MessageData
FROM stg_finwire_cmp
WHERE COALESCE(TRIM(SPrating), '') NOT IN (
    'AAA', 'AA', 'AA+', 'AA-',
    'A', 'A+', 'A-',
    'BBB', 'BBB+', 'BBB-',
    'BB', 'BB+', 'BB-',
    'B', 'B+', 'B-',
    'CCC', 'CCC+', 'CCC-',
    'CC', 'C', 'D'
);
