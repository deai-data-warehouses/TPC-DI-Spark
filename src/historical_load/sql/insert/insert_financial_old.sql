WITH finwire_fin AS (
    SELECT
        *,
        TO_TIMESTAMP(PTS, 'yyyyMMdd-HHmmss') AS RecordPTS -- In the View it is a string
    FROM stg_finwire_fin
)
INSERT INTO Financial (
    SK_CompanyID,
    FI_YEAR,
    FI_QTR,
    FI_QTR_START_DATE,
    FI_REVENUE,
    FI_NET_EARN,
    FI_BASIC_EPS,
    FI_DILUT_EPS,
    FI_MARGIN,
    FI_INVENTORY,
    FI_ASSETS,
    FI_LIABILITY,
    FI_OUT_BASIC,
    FI_OUT_DILUT
)
SELECT
    dc.SK_CompanyID,
    CAST(f.Year AS INT),
    CAST(f.Quarter AS INT),
    TO_DATE(f.QtrStartDate, 'yyyyMMdd'),
    CAST(f.Revenue AS DECIMAL(15,2)),
    CAST(f.Earnings AS DECIMAL(15,2)),
    CAST(f.EPS AS DECIMAL(10,2)),
    CAST(f.DilutedEPS AS DECIMAL(10,2)),
    CAST(f.Margin AS DECIMAL(10,2)),
    CAST(f.Inventory AS DECIMAL(15,2)),
    CAST(f.Assets AS DECIMAL(15,2)),
    CAST(f.Liabilities AS DECIMAL(15,2)),
    CAST(f.ShOut AS BIGINT),
    CAST(f.DilutedShOut AS BIGINT)
FROM finwire_fin f
JOIN DimCompany dc
    ON f.RecordPTS >= dc.EffectiveDate
   AND f.RecordPTS < dc.EndDate
   AND (
        (
            -- Either it is an ID with 10 digits
            TRIM(f.CoNameOrCIK) RLIKE '^[0-9]{10}$'
            AND dc.CompanyID = TRY_CAST(TRIM(f.CoNameOrCIK) AS BIGINT)
        )
        OR
        (
            -- or a Name
            NOT (TRIM(f.CoNameOrCIK) RLIKE '^[0-9]{10}$')
            AND dc.Name = TRIM(f.CoNameOrCIK)
        )
   );