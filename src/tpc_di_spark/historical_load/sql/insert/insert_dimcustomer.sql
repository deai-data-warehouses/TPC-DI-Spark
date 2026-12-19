-- Spec 4.5.4.1 - 4.5.4.3: DimCustomer Historical Load (Batch 1).
-- Missing XML elements/attributes are NULL (retain previous value on UPDCUST);
-- explicitly empty XML elements (<Element />) or attributes ("") are '' in stg_customermgmt
-- and are carried forward as '' then converted to NULL via NULLIF(..., '').
WITH filtered_actions AS (
    SELECT
        ActionType,
        ActionTS,
        CAST(Customer.C_ID AS BIGINT) AS CustomerID,
        TRIM(Customer.C_TAX_ID) AS TaxID,
        CASE
            WHEN ActionType = 'INACT' THEN 'INAC'
            ELSE 'ACTV'
        END AS StatusID,
        TRIM(Customer.Name.C_L_NAME) AS LastName,
        TRIM(Customer.Name.C_F_NAME) AS FirstName,
        TRIM(Customer.Name.C_M_NAME) AS MiddleInitial,
        TRIM(Customer.C_GNDR) AS Gender,
        TRIM(Customer.C_TIER) AS TierRaw,
        TRIM(Customer.C_DOB) AS DOBRaw,
        TRIM(Customer.Address.C_ADLINE1) AS AddressLine1,
        TRIM(Customer.Address.C_ADLINE2) AS AddressLine2,
        TRIM(Customer.Address.C_ZIPCODE) AS PostalCode,
        TRIM(Customer.Address.C_CITY) AS City,
        TRIM(Customer.Address.C_STATE_PROV) AS StateProv,
        TRIM(Customer.Address.C_CTRY) AS Country,
        CASE
            WHEN Customer.ContactInfo.C_PHONE_1 IS NULL THEN NULL
            WHEN NULLIF(TRIM(Customer.ContactInfo.C_PHONE_1.C_CTRY_CODE), '') IS NOT NULL
                 AND NULLIF(TRIM(Customer.ContactInfo.C_PHONE_1.C_AREA_CODE), '') IS NOT NULL
                 AND NULLIF(TRIM(Customer.ContactInfo.C_PHONE_1.C_LOCAL), '') IS NOT NULL
                THEN CONCAT(
                    '+', TRIM(Customer.ContactInfo.C_PHONE_1.C_CTRY_CODE),
                    ' (', TRIM(Customer.ContactInfo.C_PHONE_1.C_AREA_CODE), ') ',
                    TRIM(Customer.ContactInfo.C_PHONE_1.C_LOCAL),
                    COALESCE(NULLIF(TRIM(Customer.ContactInfo.C_PHONE_1.C_EXT), ''), '')
                )
            WHEN NULLIF(TRIM(Customer.ContactInfo.C_PHONE_1.C_CTRY_CODE), '') IS NULL
                 AND NULLIF(TRIM(Customer.ContactInfo.C_PHONE_1.C_AREA_CODE), '') IS NOT NULL
                 AND NULLIF(TRIM(Customer.ContactInfo.C_PHONE_1.C_LOCAL), '') IS NOT NULL
                THEN CONCAT(
                    '(', TRIM(Customer.ContactInfo.C_PHONE_1.C_AREA_CODE), ') ',
                    TRIM(Customer.ContactInfo.C_PHONE_1.C_LOCAL),
                    COALESCE(NULLIF(TRIM(Customer.ContactInfo.C_PHONE_1.C_EXT), ''), '')
                )
            WHEN NULLIF(TRIM(Customer.ContactInfo.C_PHONE_1.C_CTRY_CODE), '') IS NULL
                 AND NULLIF(TRIM(Customer.ContactInfo.C_PHONE_1.C_AREA_CODE), '') IS NULL
                 AND NULLIF(TRIM(Customer.ContactInfo.C_PHONE_1.C_LOCAL), '') IS NOT NULL
                THEN CONCAT(
                    TRIM(Customer.ContactInfo.C_PHONE_1.C_LOCAL),
                    COALESCE(NULLIF(TRIM(Customer.ContactInfo.C_PHONE_1.C_EXT), ''), '')
                )
            ELSE ''
        END AS Phone1,
        CASE
            WHEN Customer.ContactInfo.C_PHONE_2 IS NULL THEN NULL
            WHEN NULLIF(TRIM(Customer.ContactInfo.C_PHONE_2.C_CTRY_CODE), '') IS NOT NULL
                 AND NULLIF(TRIM(Customer.ContactInfo.C_PHONE_2.C_AREA_CODE), '') IS NOT NULL
                 AND NULLIF(TRIM(Customer.ContactInfo.C_PHONE_2.C_LOCAL), '') IS NOT NULL
                THEN CONCAT(
                    '+', TRIM(Customer.ContactInfo.C_PHONE_2.C_CTRY_CODE),
                    ' (', TRIM(Customer.ContactInfo.C_PHONE_2.C_AREA_CODE), ') ',
                    TRIM(Customer.ContactInfo.C_PHONE_2.C_LOCAL),
                    COALESCE(NULLIF(TRIM(Customer.ContactInfo.C_PHONE_2.C_EXT), ''), '')
                )
            WHEN NULLIF(TRIM(Customer.ContactInfo.C_PHONE_2.C_CTRY_CODE), '') IS NULL
                 AND NULLIF(TRIM(Customer.ContactInfo.C_PHONE_2.C_AREA_CODE), '') IS NOT NULL
                 AND NULLIF(TRIM(Customer.ContactInfo.C_PHONE_2.C_LOCAL), '') IS NOT NULL
                THEN CONCAT(
                    '(', TRIM(Customer.ContactInfo.C_PHONE_2.C_AREA_CODE), ') ',
                    TRIM(Customer.ContactInfo.C_PHONE_2.C_LOCAL),
                    COALESCE(NULLIF(TRIM(Customer.ContactInfo.C_PHONE_2.C_EXT), ''), '')
                )
            WHEN NULLIF(TRIM(Customer.ContactInfo.C_PHONE_2.C_CTRY_CODE), '') IS NULL
                 AND NULLIF(TRIM(Customer.ContactInfo.C_PHONE_2.C_AREA_CODE), '') IS NULL
                 AND NULLIF(TRIM(Customer.ContactInfo.C_PHONE_2.C_LOCAL), '') IS NOT NULL
                THEN CONCAT(
                    TRIM(Customer.ContactInfo.C_PHONE_2.C_LOCAL),
                    COALESCE(NULLIF(TRIM(Customer.ContactInfo.C_PHONE_2.C_EXT), ''), '')
                )
            ELSE ''
        END AS Phone2,
        CASE
            WHEN Customer.ContactInfo.C_PHONE_3 IS NULL THEN NULL
            WHEN NULLIF(TRIM(Customer.ContactInfo.C_PHONE_3.C_CTRY_CODE), '') IS NOT NULL
                 AND NULLIF(TRIM(Customer.ContactInfo.C_PHONE_3.C_AREA_CODE), '') IS NOT NULL
                 AND NULLIF(TRIM(Customer.ContactInfo.C_PHONE_3.C_LOCAL), '') IS NOT NULL
                THEN CONCAT(
                    '+', TRIM(Customer.ContactInfo.C_PHONE_3.C_CTRY_CODE),
                    ' (', TRIM(Customer.ContactInfo.C_PHONE_3.C_AREA_CODE), ') ',
                    TRIM(Customer.ContactInfo.C_PHONE_3.C_LOCAL),
                    COALESCE(NULLIF(TRIM(Customer.ContactInfo.C_PHONE_3.C_EXT), ''), '')
                )
            WHEN NULLIF(TRIM(Customer.ContactInfo.C_PHONE_3.C_CTRY_CODE), '') IS NULL
                 AND NULLIF(TRIM(Customer.ContactInfo.C_PHONE_3.C_AREA_CODE), '') IS NOT NULL
                 AND NULLIF(TRIM(Customer.ContactInfo.C_PHONE_3.C_LOCAL), '') IS NOT NULL
                THEN CONCAT(
                    '(', TRIM(Customer.ContactInfo.C_PHONE_3.C_AREA_CODE), ') ',
                    TRIM(Customer.ContactInfo.C_PHONE_3.C_LOCAL),
                    COALESCE(NULLIF(TRIM(Customer.ContactInfo.C_PHONE_3.C_EXT), ''), '')
                )
            WHEN NULLIF(TRIM(Customer.ContactInfo.C_PHONE_3.C_CTRY_CODE), '') IS NULL
                 AND NULLIF(TRIM(Customer.ContactInfo.C_PHONE_3.C_AREA_CODE), '') IS NULL
                 AND NULLIF(TRIM(Customer.ContactInfo.C_PHONE_3.C_LOCAL), '') IS NOT NULL
                THEN CONCAT(
                    TRIM(Customer.ContactInfo.C_PHONE_3.C_LOCAL),
                    COALESCE(NULLIF(TRIM(Customer.ContactInfo.C_PHONE_3.C_EXT), ''), '')
                )
            ELSE ''
        END AS Phone3,
        TRIM(Customer.ContactInfo.C_PRIM_EMAIL) AS Email1,
        TRIM(Customer.ContactInfo.C_ALT_EMAIL) AS Email2,
        TRIM(Customer.TaxInfo.C_NAT_TX_ID) AS NationalTaxID,
        TRIM(Customer.TaxInfo.C_LCL_TX_ID) AS LocalTaxID,
        CAST(TO_TIMESTAMP(ActionTS) AS DATE) AS EffectiveDate
    FROM stg_customermgmt
    WHERE ActionType IN ('NEW', 'UPDCUST', 'INACT')
),
scd_filled AS (
    SELECT
        ActionTS,
        CustomerID,
        NULLIF(LAST_VALUE(TaxID, TRUE) OVER w, '') AS TaxID,
        StatusID,
        NULLIF(LAST_VALUE(LastName, TRUE) OVER w, '') AS LastName,
        NULLIF(LAST_VALUE(FirstName, TRUE) OVER w, '') AS FirstName,
        NULLIF(LAST_VALUE(MiddleInitial, TRUE) OVER w, '') AS MiddleInitial,
        CASE
            WHEN UPPER(NULLIF(LAST_VALUE(Gender, TRUE) OVER w, '')) IN ('M', 'F')
                THEN UPPER(NULLIF(LAST_VALUE(Gender, TRUE) OVER w, ''))
            ELSE 'U'
        END AS Gender,
        TRY_CAST(NULLIF(LAST_VALUE(TierRaw, TRUE) OVER w, '') AS INT) AS Tier,
        TRY_CAST(NULLIF(LAST_VALUE(DOBRaw, TRUE) OVER w, '') AS DATE) AS DOB,
        NULLIF(LAST_VALUE(AddressLine1, TRUE) OVER w, '') AS AddressLine1,
        NULLIF(LAST_VALUE(AddressLine2, TRUE) OVER w, '') AS AddressLine2,
        NULLIF(LAST_VALUE(PostalCode, TRUE) OVER w, '') AS PostalCode,
        NULLIF(LAST_VALUE(City, TRUE) OVER w, '') AS City,
        NULLIF(LAST_VALUE(StateProv, TRUE) OVER w, '') AS StateProv,
        NULLIF(LAST_VALUE(Country, TRUE) OVER w, '') AS Country,
        NULLIF(LAST_VALUE(Phone1, TRUE) OVER w, '') AS Phone1,
        NULLIF(LAST_VALUE(Phone2, TRUE) OVER w, '') AS Phone2,
        NULLIF(LAST_VALUE(Phone3, TRUE) OVER w, '') AS Phone3,
        NULLIF(LAST_VALUE(Email1, TRUE) OVER w, '') AS Email1,
        NULLIF(LAST_VALUE(Email2, TRUE) OVER w, '') AS Email2,
        NULLIF(LAST_VALUE(NationalTaxID, TRUE) OVER w, '') AS NationalTaxID,
        NULLIF(LAST_VALUE(LocalTaxID, TRUE) OVER w, '') AS LocalTaxID,
        EffectiveDate,
        COALESCE(
            LEAD(EffectiveDate) OVER (PARTITION BY CustomerID ORDER BY TO_TIMESTAMP(ActionTS), ActionTS),
            DATE('9999-12-31')
        ) AS EndDate,
        LEAD(ActionTS) OVER (PARTITION BY CustomerID ORDER BY TO_TIMESTAMP(ActionTS), ActionTS) IS NULL AS IsCurrent
    FROM filtered_actions
    WINDOW w AS (
        PARTITION BY CustomerID
        ORDER BY TO_TIMESTAMP(ActionTS), ActionTS
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    )
)
INSERT INTO DimCustomer (
    SK_CustomerID,
    CustomerID,
    TaxID,
    Status,
    LastName,
    FirstName,
    MiddleInitial,
    Gender,
    Tier,
    DOB,
    AddressLine1,
    AddressLine2,
    PostalCode,
    City,
    StateProv,
    Country,
    Phone1,
    Phone2,
    Phone3,
    Email1,
    Email2,
    NationalTaxRateDesc,
    NationalTaxRate,
    LocalTaxRateDesc,
    LocalTaxRate,
    AgencyID,
    CreditRating,
    NetWorth,
    MarketingNameplate,
    IsCurrent,
    BatchID,
    EffectiveDate,
    EndDate
)
SELECT
    CAST(ROW_NUMBER() OVER (ORDER BY c.CustomerID, TO_TIMESTAMP(c.ActionTS), c.ActionTS) AS BIGINT) AS SK_CustomerID,
    c.CustomerID,
    c.TaxID,
    -- Spec 4.5.4.3: Status is 'ACTIVE' (NEW/UPDCUST) or 'INACTIVE' (INACT)
    UPPER(st.ST_NAME) AS Status,
    c.LastName,
    c.FirstName,
    c.MiddleInitial,
    c.Gender,
    c.Tier,
    c.DOB,
    c.AddressLine1,
    c.AddressLine2,
    c.PostalCode,
    c.City,
    c.StateProv,
    c.Country,
    c.Phone1,
    c.Phone2,
    c.Phone3,
    c.Email1,
    c.Email2,
    nat_tx.TX_NAME AS NationalTaxRateDesc,
    nat_tx.TX_RATE AS NationalTaxRate,
    lcl_tx.TX_NAME AS LocalTaxRateDesc,
    lcl_tx.TX_RATE AS LocalTaxRate,
    -- TODO: Once the Prospect warehouse table is loaded, join Prospect instead of stg_Prospect
    -- and copy Prospect.MarketingNameplate directly instead of computing it inline here.
    p.AgencyID,
    TRY_CAST(NULLIF(TRIM(p.CreditRating), '') AS INT) AS CreditRating,
    TRY_CAST(NULLIF(TRIM(p.NetWorth), '') AS BIGINT) AS NetWorth,
    NULLIF(CONCAT_WS('+',
        CASE WHEN TRY_CAST(p.NetWorth AS BIGINT) > 1000000 OR TRY_CAST(p.Income AS INT) > 200000 THEN 'HighValue' END,
        CASE WHEN TRY_CAST(p.NumberChildren AS INT) > 3 OR TRY_CAST(p.NumberCreditCards AS INT) > 5 THEN 'Expenses' END,
        CASE WHEN TRY_CAST(p.Age AS INT) > 45 THEN 'Boomer' END,
        CASE WHEN TRY_CAST(p.Income AS INT) < 50000 OR TRY_CAST(p.CreditRating AS INT) < 600 OR TRY_CAST(p.NetWorth AS BIGINT) < 100000 THEN 'MoneyAlert' END,
        CASE WHEN TRY_CAST(p.NumberCars AS INT) > 3 OR TRY_CAST(p.NumberCreditCards AS INT) > 7 THEN 'Spender' END,
        CASE WHEN TRY_CAST(p.Age AS INT) < 25 AND TRY_CAST(p.NetWorth AS BIGINT) > 1000000 THEN 'Inherited' END
    ), '') AS MarketingNameplate,
    c.IsCurrent,
    1 AS BatchID,
    c.EffectiveDate,
    c.EndDate
FROM scd_filled c
JOIN StatusType st
    ON c.StatusID = st.ST_ID
LEFT JOIN TaxRate nat_tx
    ON c.NationalTaxID = nat_tx.TX_ID
LEFT JOIN TaxRate lcl_tx
    ON c.LocalTaxID = lcl_tx.TX_ID
-- Spec 4.5.4.3: Prospect demographic data applies ONLY when there are no newer UPDCUST/INACT
-- records for this CustomerID (i.e., c.IsCurrent = TRUE); older versions must have NULLs.
LEFT JOIN stg_Prospect p
    ON c.IsCurrent = TRUE
   AND UPPER(c.LastName) = UPPER(p.LastName)
   AND UPPER(c.FirstName) = UPPER(p.FirstName)
   AND UPPER(c.AddressLine1) = UPPER(p.AddressLine1)
   AND UPPER(COALESCE(c.AddressLine2, '')) = UPPER(COALESCE(p.AddressLine2, ''))
   AND UPPER(c.PostalCode) = UPPER(p.PostalCode);
