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
            WHEN NULLIF(TRIM(Customer.ContactInfo.C_PHONE_1.C_AREA_CODE), '') IS NULL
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
            WHEN NULLIF(TRIM(Customer.ContactInfo.C_PHONE_2.C_AREA_CODE), '') IS NULL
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
            WHEN NULLIF(TRIM(Customer.ContactInfo.C_PHONE_3.C_AREA_CODE), '') IS NULL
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
        CAST(TO_TIMESTAMP(ActionTS) AS DATE) AS EffectiveDate,
        ActionSeq
    FROM stg_customermgmt
    WHERE ActionType IN ('NEW', 'UPDCUST', 'INACT')
),
scd_filled AS (
    SELECT
        ActionTS,
        ActionSeq,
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
        EffectiveDate
    FROM filtered_actions
    WINDOW w AS (
        PARTITION BY CustomerID
        ORDER BY TO_TIMESTAMP(ActionTS), ActionSeq
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    )
),
daily_scd AS (
    -- Spec 4.4.1.5: At most one customer version per day; keep the last action of the day.
    SELECT *
    FROM (
        SELECT
            *,
            ROW_NUMBER() OVER (
                PARTITION BY CustomerID, EffectiveDate
                ORDER BY TO_TIMESTAMP(ActionTS) DESC, ActionSeq DESC
            ) AS rn_day
        FROM scd_filled
    )
    WHERE rn_day = 1
),
customer_versions AS (
    SELECT
        *,
        COALESCE(
            LEAD(EffectiveDate) OVER (PARTITION BY CustomerID ORDER BY EffectiveDate),
            DATE('9999-12-31')
        ) AS EndDate,
        LEAD(EffectiveDate) OVER (PARTITION BY CustomerID ORDER BY EffectiveDate) IS NULL AS IsCurrent
    FROM daily_scd
),
prospect_parsed AS (
    SELECT
        NULLIF(TRIM(AgencyID), '') AS AgencyID,
        UPPER(TRIM(LastName)) AS LastNameUpper,
        UPPER(TRIM(FirstName)) AS FirstNameUpper,
        UPPER(TRIM(AddressLine1)) AS AddressLine1Upper,
        UPPER(COALESCE(TRIM(AddressLine2), '')) AS AddressLine2Upper,
        UPPER(TRIM(PostalCode)) AS PostalCodeUpper,
        TRY_CAST(NULLIF(TRIM(Income), '') AS INT) AS Income,
        TRY_CAST(NULLIF(TRIM(NumberCars), '') AS INT) AS NumberCars,
        TRY_CAST(NULLIF(TRIM(NumberChildren), '') AS INT) AS NumberChildren,
        TRY_CAST(NULLIF(TRIM(Age), '') AS INT) AS Age,
        TRY_CAST(NULLIF(TRIM(CreditRating), '') AS INT) AS CreditRating,
        TRY_CAST(NULLIF(TRIM(NumberCreditCards), '') AS INT) AS NumberCreditCards,
        TRY_CAST(NULLIF(TRIM(NetWorth), '') AS BIGINT) AS NetWorth
    FROM stg_Prospect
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
    CAST(ROW_NUMBER() OVER (ORDER BY c.CustomerID, c.EffectiveDate) AS BIGINT) AS SK_CustomerID,
    c.CustomerID,
    c.TaxID,
    -- Spec 4.5.4.3 / StatusType: Status is 'Active' (NEW/UPDCUST) or 'Inactive' (INACT)
    st.ST_NAME AS Status,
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
    -- Read from stg_Prospect directly because warehouse Prospect (Prospect.IsCustomer) depends on DimCustomer.
    p.AgencyID,
    p.CreditRating,
    p.NetWorth,
    NULLIF(CONCAT_WS('+',
        CASE WHEN p.NetWorth > 1000000 OR p.Income > 200000 THEN 'HighValue' END,
        CASE WHEN p.NumberChildren > 3 OR p.NumberCreditCards > 5 THEN 'Expenses' END,
        CASE WHEN p.Age > 45 THEN 'Boomer' END,
        CASE WHEN p.Income < 50000 OR p.CreditRating < 600 OR p.NetWorth < 100000 THEN 'MoneyAlert' END,
        CASE WHEN p.NumberCars > 3 OR p.NumberCreditCards > 7 THEN 'Spender' END,
        CASE WHEN p.Age < 25 AND p.NetWorth > 1000000 THEN 'Inherited' END
    ), '') AS MarketingNameplate,
    c.IsCurrent,
    1 AS BatchID,
    c.EffectiveDate,
    c.EndDate
FROM customer_versions c
JOIN StatusType st
    ON c.StatusID = st.ST_ID
LEFT JOIN TaxRate nat_tx
    ON c.NationalTaxID = nat_tx.TX_ID
LEFT JOIN TaxRate lcl_tx
    ON c.LocalTaxID = lcl_tx.TX_ID
-- Spec 4.5.4.3: Prospect demographic data applies ONLY to current ACTIVE records
-- (NEW/UPDCUST with no newer UPDCUST/INACT); older versions and INACT rows must have NULLs.
LEFT JOIN prospect_parsed p
    ON c.IsCurrent = TRUE
   AND c.StatusID = 'ACTV'
   AND UPPER(c.LastName) = p.LastNameUpper
   AND UPPER(c.FirstName) = p.FirstNameUpper
   AND UPPER(c.AddressLine1) = p.AddressLine1Upper
   AND UPPER(COALESCE(c.AddressLine2, '')) = p.AddressLine2Upper
   AND UPPER(c.PostalCode) = p.PostalCodeUpper;

-- Spec 4.5.4.4: Log an Alert in DImessages for NEW customers whose C_TIER is missing or not in (1, 2, 3).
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
    'DimCustomer' AS MessageSource,
    'Invalid customer tier' AS MessageText,
    'Alert' AS MessageType,
    CONCAT('C_ID = ', CAST(Customer.C_ID AS BIGINT), ', C_TIER = ', COALESCE(TRIM(Customer.C_TIER), '')) AS MessageData
FROM stg_customermgmt
WHERE ActionType = 'NEW'
  AND (
      Customer.C_TIER IS NULL
      OR TRIM(Customer.C_TIER) NOT IN ('1', '2', '3')
  );

-- Spec 4.5.4.5: Log an Alert in DImessages for NEW customers whose DOB is over 100 years old or in the future relative to BatchDate.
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
    'DimCustomer' AS MessageSource,
    'DOB out of range' AS MessageText,
    'Alert' AS MessageType,
    CONCAT('C_ID = ', CAST(Customer.C_ID AS BIGINT), ', C_DOB = ', TRIM(Customer.C_DOB)) AS MessageData
FROM stg_customermgmt
CROSS JOIN (
    SELECT CAST(TRIM(BatchDate) AS DATE) AS BatchDate
    FROM stg_BatchDate
    LIMIT 1
) bd
WHERE ActionType = 'NEW'
  AND (
      CAST(TRIM(Customer.C_DOB) AS DATE) < ADD_MONTHS(bd.BatchDate, -1200)
      OR CAST(TRIM(Customer.C_DOB) AS DATE) > bd.BatchDate
  );
