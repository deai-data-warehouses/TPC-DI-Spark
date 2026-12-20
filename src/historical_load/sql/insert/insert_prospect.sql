-- Spec 4.5.15.1: Prospect Historical Load (Batch 1).
WITH batch_date AS (
    SELECT d.SK_DateID
    FROM stg_BatchDate bd
    JOIN DimDate d
        ON d.DateValue = CAST(TRIM(bd.BatchDate) AS DATE)
),
parsed AS (
    SELECT
        TRIM(p.AgencyID) AS AgencyID,
        bd.SK_DateID AS SK_RecordDateID,
        bd.SK_DateID AS SK_UpdateDateID,
        1 AS BatchID,
        EXISTS (
            SELECT 1
            FROM DimCustomer c
            WHERE c.IsCurrent = TRUE
              AND c.Status = 'Active'
              AND UPPER(TRIM(c.FirstName)) = UPPER(TRIM(p.FirstName))
              AND UPPER(TRIM(c.LastName)) = UPPER(TRIM(p.LastName))
              AND UPPER(TRIM(c.AddressLine1)) = UPPER(TRIM(p.AddressLine1))
              AND UPPER(COALESCE(TRIM(c.AddressLine2), '')) = UPPER(COALESCE(TRIM(p.AddressLine2), ''))
              AND UPPER(TRIM(c.PostalCode)) = UPPER(TRIM(p.PostalCode))
        ) AS IsCustomer,
        TRIM(p.LastName) AS LastName,
        TRIM(p.FirstName) AS FirstName,
        NULLIF(TRIM(p.MiddleInitial), '') AS MiddleInitial,
        NULLIF(TRIM(p.Gender), '') AS Gender,
        NULLIF(TRIM(p.AddressLine1), '') AS AddressLine1,
        NULLIF(TRIM(p.AddressLine2), '') AS AddressLine2,
        NULLIF(TRIM(p.PostalCode), '') AS PostalCode,
        TRIM(p.City) AS City,
        TRIM(p.State) AS State,
        NULLIF(TRIM(p.Country), '') AS Country,
        NULLIF(TRIM(p.Phone), '') AS Phone,
        TRY_CAST(NULLIF(TRIM(p.Income), '') AS INT) AS Income,
        TRY_CAST(NULLIF(TRIM(p.NumberCars), '') AS INT) AS NumberCars,
        TRY_CAST(NULLIF(TRIM(p.NumberChildren), '') AS INT) AS NumberChildren,
        NULLIF(TRIM(p.MaritalStatus), '') AS MaritalStatus,
        TRY_CAST(NULLIF(TRIM(p.Age), '') AS INT) AS Age,
        TRY_CAST(NULLIF(TRIM(p.CreditRating), '') AS INT) AS CreditRating,
        NULLIF(TRIM(p.OwnOrRentFlag), '') AS OwnOrRentFlag,
        NULLIF(TRIM(p.Employer), '') AS Employer,
        TRY_CAST(NULLIF(TRIM(p.NumberCreditCards), '') AS INT) AS NumberCreditCards,
        TRY_CAST(NULLIF(TRIM(p.NetWorth), '') AS BIGINT) AS NetWorth
    FROM stg_Prospect p
    CROSS JOIN batch_date bd
)
INSERT INTO Prospect (
    AgencyID,
    SK_RecordDateID,
    SK_UpdateDateID,
    BatchID,
    IsCustomer,
    LastName,
    FirstName,
    MiddleInitial,
    Gender,
    AddressLine1,
    AddressLine2,
    PostalCode,
    City,
    State,
    Country,
    Phone,
    Income,
    NumberCars,
    NumberChildren,
    MaritalStatus,
    Age,
    CreditRating,
    OwnOrRentFlag,
    Employer,
    NumberCreditCards,
    NetWorth,
    MarketingNameplate
)
SELECT
    AgencyID,
    SK_RecordDateID,
    SK_UpdateDateID,
    BatchID,
    IsCustomer,
    LastName,
    FirstName,
    MiddleInitial,
    Gender,
    AddressLine1,
    AddressLine2,
    PostalCode,
    City,
    State,
    Country,
    Phone,
    Income,
    NumberCars,
    NumberChildren,
    MaritalStatus,
    Age,
    CreditRating,
    OwnOrRentFlag,
    Employer,
    NumberCreditCards,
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
    ) AS MarketingNameplate
FROM parsed;

-- Spec 4.5.15.2: Log the total number of Batch 1 Prospect rows inserted into DImessages.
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
    'Prospect' AS MessageSource,
    'Inserted rows' AS MessageText,
    'Status' AS MessageType,
    CAST(COUNT(*) AS STRING) AS MessageData
FROM Prospect
WHERE BatchID = 1;
