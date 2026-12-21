-- Spec 4.6.14.1 - 4.6.14.2: Prospect Incremental Update (Batch 2+).
-- 1. Merge stg_Prospect into Prospect on AgencyID (preserving SK_UpdateDateID when none of the 21 input fields changed).
MERGE INTO Prospect AS target
USING (
    WITH batch_meta AS (
        SELECT
            bm.BatchID,
            d.SK_DateID AS SK_BatchDateID
        FROM stg_batch_meta bm
        JOIN DimDate d
            ON bm.BatchDate = d.DateValue
        LIMIT 1
    ),
    parsed AS (
        SELECT
            TRIM(p.AgencyID) AS AgencyID,
            bm.SK_BatchDateID,
            bm.BatchID,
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
        CROSS JOIN batch_meta bm
    )
    SELECT
        AgencyID,
        SK_BatchDateID,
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
    FROM parsed
) AS source
ON target.AgencyID = source.AgencyID
WHEN MATCHED THEN UPDATE SET
    target.SK_RecordDateID = source.SK_BatchDateID,
    target.SK_UpdateDateID = CASE
        WHEN NOT (
            target.LastName <=> source.LastName
            AND target.FirstName <=> source.FirstName
            AND target.MiddleInitial <=> source.MiddleInitial
            AND target.Gender <=> source.Gender
            AND target.AddressLine1 <=> source.AddressLine1
            AND target.AddressLine2 <=> source.AddressLine2
            AND target.PostalCode <=> source.PostalCode
            AND target.City <=> source.City
            AND target.State <=> source.State
            AND target.Country <=> source.Country
            AND target.Phone <=> source.Phone
            AND target.Income <=> source.Income
            AND target.NumberCars <=> source.NumberCars
            AND target.NumberChildren <=> source.NumberChildren
            AND target.MaritalStatus <=> source.MaritalStatus
            AND target.Age <=> source.Age
            AND target.CreditRating <=> source.CreditRating
            AND target.OwnOrRentFlag <=> source.OwnOrRentFlag
            AND target.Employer <=> source.Employer
            AND target.NumberCreditCards <=> source.NumberCreditCards
            AND target.NetWorth <=> source.NetWorth
        ) THEN source.SK_BatchDateID
        ELSE target.SK_UpdateDateID
    END,
    target.BatchID = source.BatchID,
    target.IsCustomer = source.IsCustomer,
    target.LastName = source.LastName,
    target.FirstName = source.FirstName,
    target.MiddleInitial = source.MiddleInitial,
    target.Gender = source.Gender,
    target.AddressLine1 = source.AddressLine1,
    target.AddressLine2 = source.AddressLine2,
    target.PostalCode = source.PostalCode,
    target.City = source.City,
    target.State = source.State,
    target.Country = source.Country,
    target.Phone = source.Phone,
    target.Income = source.Income,
    target.NumberCars = source.NumberCars,
    target.NumberChildren = source.NumberChildren,
    target.MaritalStatus = source.MaritalStatus,
    target.Age = source.Age,
    target.CreditRating = source.CreditRating,
    target.OwnOrRentFlag = source.OwnOrRentFlag,
    target.Employer = source.Employer,
    target.NumberCreditCards = source.NumberCreditCards,
    target.NetWorth = source.NetWorth,
    target.MarketingNameplate = source.MarketingNameplate
WHEN NOT MATCHED THEN INSERT (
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
) VALUES (
    source.AgencyID,
    source.SK_BatchDateID,
    source.SK_BatchDateID,
    source.BatchID,
    source.IsCustomer,
    source.LastName,
    source.FirstName,
    source.MiddleInitial,
    source.Gender,
    source.AddressLine1,
    source.AddressLine2,
    source.PostalCode,
    source.City,
    source.State,
    source.Country,
    source.Phone,
    source.Income,
    source.NumberCars,
    source.NumberChildren,
    source.MaritalStatus,
    source.Age,
    source.CreditRating,
    source.OwnOrRentFlag,
    source.Employer,
    source.NumberCreditCards,
    source.NetWorth,
    source.MarketingNameplate
);

-- 2. Refresh IsCustomer on prior-batch Prospect rows absent from the current batch file
-- without altering SK_RecordDateID, SK_UpdateDateID, or BatchID.
MERGE INTO Prospect AS target
USING (
    SELECT
        p.AgencyID,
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
        ) AS new_is_customer
    FROM Prospect p
    LEFT ANTI JOIN stg_Prospect sp
        ON p.AgencyID = TRIM(sp.AgencyID)
) AS source
ON target.AgencyID = source.AgencyID
WHEN MATCHED AND target.IsCustomer <> source.new_is_customer THEN UPDATE SET
    target.IsCustomer = source.new_is_customer;

-- 3. Spec 4.6.14.2: Log Source rows, Inserted rows, and Updated rows to DImessages.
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
    'Prospect' AS MessageSource,
    msg.MessageText,
    'Status' AS MessageType,
    CAST(msg.MessageData AS STRING) AS MessageData
FROM stg_prospect_merge_counts c
CROSS JOIN (
    SELECT BatchID
    FROM stg_batch_meta
    LIMIT 1
) bm
LATERAL VIEW EXPLODE(
    ARRAY(
        STRUCT('Source rows' AS MessageText, c.source_rows AS MessageData),
        STRUCT('Inserted rows' AS MessageText, c.inserted_rows AS MessageData),
        STRUCT('Updated rows' AS MessageText, c.updated_rows AS MessageData)
    )
) t AS msg;
