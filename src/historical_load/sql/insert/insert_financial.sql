WITH finwire_fin AS (
    SELECT
        *,
        TO_TIMESTAMP(PTS, 'yyyyMMdd-HHmmss') AS RecordPTS, -- In the View it is a string
        -- Computed once per record instead of once per (record, DimCompany row) pair
        TRIM(CoNameOrCIK) AS CoNameOrCIK_trim,
        TRIM(CoNameOrCIK) RLIKE '^[0-9]{10}$' AS IsCIK
    FROM stg_finwire_fin
),
-- CoNameOrCIK is either a 10-digit CIK or a company name. Matching both in one
-- join needs an OR, which rules out an equi-join and forces a nested loop join
-- (every record compared against every DimCompany row). Each branch below is an
-- equi-join on its own key; the branches are disjoint (IsCIK vs NOT IsCIK).
financial_with_company AS (
    SELECT dc.SK_CompanyID, f.*
    FROM finwire_fin f
    JOIN DimCompany dc
        ON dc.CompanyID = TRY_CAST(f.CoNameOrCIK_trim AS BIGINT)
       AND f.IsCIK
       AND f.RecordPTS >= dc.EffectiveDate
       AND f.RecordPTS < dc.EndDate

    UNION ALL

    SELECT dc.SK_CompanyID, f.*
    FROM finwire_fin f
    JOIN DimCompany dc
        ON dc.Name = f.CoNameOrCIK_trim
       AND NOT f.IsCIK
       AND f.RecordPTS >= dc.EffectiveDate
       AND f.RecordPTS < dc.EndDate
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
    f.SK_CompanyID,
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
FROM financial_with_company f;
