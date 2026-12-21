-- Spec 4.6.4.1 / 4.6.4.3 / 4.4.1.6.2: Effective latest Prospect state per AgencyID.
-- Overlays current batch stg_Prospect onto the existing Prospect warehouse table
-- so DimCustomer sees both newly updated prospects and prior-batch prospects
-- absent from the current batch file.
CREATE OR REPLACE TEMP VIEW stg_prospect_latest AS
WITH current_batch_parsed AS (
    SELECT
        TRIM(AgencyID) AS AgencyID,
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
),
current_batch_latest AS (
    SELECT
        AgencyID,
        LastNameUpper,
        FirstNameUpper,
        AddressLine1Upper,
        AddressLine2Upper,
        PostalCodeUpper,
        CreditRating,
        NetWorth,
        NULLIF(
            CONCAT_WS(
                '+',
                CASE WHEN NetWorth > 1000000 OR Income > 200000 THEN 'HighValue' END,
                CASE WHEN NumberChildren > 3 OR NumberCreditCards > 5 THEN 'Expenses' END,
                CASE WHEN Age > 45 THEN 'Boomer' END,
                CASE WHEN Income < 50000 OR CreditRating < 600 OR NetWorth < 100000 THEN 'MoneyAlert' END,
                CASE WHEN NumberCars > 3 OR NumberCreditCards > 7 THEN 'Spender' END,
                CASE WHEN Age < 25 AND NetWorth > 1000000 THEN 'Inherited' END
            ),
            ''
        ) AS MarketingNameplate,
        TRUE AS FromCurrentBatch
    FROM current_batch_parsed
),
carried_over_prospects AS (
    SELECT
        p.AgencyID,
        UPPER(TRIM(p.LastName)) AS LastNameUpper,
        UPPER(TRIM(p.FirstName)) AS FirstNameUpper,
        UPPER(TRIM(p.AddressLine1)) AS AddressLine1Upper,
        UPPER(COALESCE(TRIM(p.AddressLine2), '')) AS AddressLine2Upper,
        UPPER(TRIM(p.PostalCode)) AS PostalCodeUpper,
        p.CreditRating,
        p.NetWorth,
        p.MarketingNameplate,
        FALSE AS FromCurrentBatch
    FROM Prospect p
    LEFT ANTI JOIN current_batch_parsed cb
        ON p.AgencyID = cb.AgencyID
)
SELECT * FROM current_batch_latest
UNION ALL
SELECT * FROM carried_over_prospects;
