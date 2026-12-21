-- Spec 4.6.4, 4.4.1.5, 4.4.1.6.2-3: DimCustomer Incremental Update (Batch 2+).
-- Consolidates Customer.txt events (latest CDC_DSN per CustomerID) and Prospect-driven
-- demographic updates into at most one SCD Type 2 version per CustomerID per batch,
-- then atomically expires prior IsCurrent=TRUE rows and inserts new versions.
MERGE INTO DimCustomer AS target
USING (
    WITH batch_meta AS (
        SELECT BatchID, BatchDate
        FROM stg_batch_meta
        LIMIT 1
    ),
    customer_dedup AS (
        SELECT
            CAST(TRIM(C_ID) AS BIGINT) AS CustomerID,
            TRIM(C_TAX_ID) AS TaxID,
            TRIM(C_ST_ID) AS StatusID,
            TRIM(C_L_NAME) AS LastName,
            TRIM(C_F_NAME) AS FirstName,
            NULLIF(TRIM(C_M_NAME), '') AS MiddleInitial,
            CASE
                WHEN UPPER(TRIM(C_GNDR)) IN ('M', 'F') THEN UPPER(TRIM(C_GNDR))
                ELSE 'U'
            END AS Gender,
            TRY_CAST(NULLIF(TRIM(C_TIER), '') AS INT) AS Tier,
            CAST(TRIM(C_DOB) AS DATE) AS DOB,
            TRIM(C_ADLINE1) AS AddressLine1,
            NULLIF(TRIM(C_ADLINE2), '') AS AddressLine2,
            TRIM(C_ZIPCODE) AS PostalCode,
            TRIM(C_CITY) AS City,
            TRIM(C_STATE_PROV) AS StateProv,
            NULLIF(TRIM(C_CTRY), '') AS Country,
            CASE
                WHEN NULLIF(TRIM(C_CTRY_1), '') IS NOT NULL
                 AND NULLIF(TRIM(C_AREA_1), '') IS NOT NULL
                 AND NULLIF(TRIM(C_LOCAL_1), '') IS NOT NULL
                    THEN CONCAT(
                        '+', TRIM(C_CTRY_1),
                        ' (', TRIM(C_AREA_1), ') ',
                        TRIM(C_LOCAL_1),
                        COALESCE(NULLIF(TRIM(C_EXT_1), ''), '')
                    )
                WHEN NULLIF(TRIM(C_CTRY_1), '') IS NULL
                 AND NULLIF(TRIM(C_AREA_1), '') IS NOT NULL
                 AND NULLIF(TRIM(C_LOCAL_1), '') IS NOT NULL
                    THEN CONCAT(
                        '(', TRIM(C_AREA_1), ') ',
                        TRIM(C_LOCAL_1),
                        COALESCE(NULLIF(TRIM(C_EXT_1), ''), '')
                    )
                WHEN NULLIF(TRIM(C_AREA_1), '') IS NULL
                 AND NULLIF(TRIM(C_LOCAL_1), '') IS NOT NULL
                    THEN CONCAT(
                        TRIM(C_LOCAL_1),
                        COALESCE(NULLIF(TRIM(C_EXT_1), ''), '')
                    )
                ELSE CAST(NULL AS STRING)
            END AS Phone1,
            CASE
                WHEN NULLIF(TRIM(C_CTRY_2), '') IS NOT NULL
                 AND NULLIF(TRIM(C_AREA_2), '') IS NOT NULL
                 AND NULLIF(TRIM(C_LOCAL_2), '') IS NOT NULL
                    THEN CONCAT(
                        '+', TRIM(C_CTRY_2),
                        ' (', TRIM(C_AREA_2), ') ',
                        TRIM(C_LOCAL_2),
                        COALESCE(NULLIF(TRIM(C_EXT_2), ''), '')
                    )
                WHEN NULLIF(TRIM(C_CTRY_2), '') IS NULL
                 AND NULLIF(TRIM(C_AREA_2), '') IS NOT NULL
                 AND NULLIF(TRIM(C_LOCAL_2), '') IS NOT NULL
                    THEN CONCAT(
                        '(', TRIM(C_AREA_2), ') ',
                        TRIM(C_LOCAL_2),
                        COALESCE(NULLIF(TRIM(C_EXT_2), ''), '')
                    )
                WHEN NULLIF(TRIM(C_AREA_2), '') IS NULL
                 AND NULLIF(TRIM(C_LOCAL_2), '') IS NOT NULL
                    THEN CONCAT(
                        TRIM(C_LOCAL_2),
                        COALESCE(NULLIF(TRIM(C_EXT_2), ''), '')
                    )
                ELSE CAST(NULL AS STRING)
            END AS Phone2,
            CASE
                WHEN NULLIF(TRIM(C_CTRY_3), '') IS NOT NULL
                 AND NULLIF(TRIM(C_AREA_3), '') IS NOT NULL
                 AND NULLIF(TRIM(C_LOCAL_3), '') IS NOT NULL
                    THEN CONCAT(
                        '+', TRIM(C_CTRY_3),
                        ' (', TRIM(C_AREA_3), ') ',
                        TRIM(C_LOCAL_3),
                        COALESCE(NULLIF(TRIM(C_EXT_3), ''), '')
                    )
                WHEN NULLIF(TRIM(C_CTRY_3), '') IS NULL
                 AND NULLIF(TRIM(C_AREA_3), '') IS NOT NULL
                 AND NULLIF(TRIM(C_LOCAL_3), '') IS NOT NULL
                    THEN CONCAT(
                        '(', TRIM(C_AREA_3), ') ',
                        TRIM(C_LOCAL_3),
                        COALESCE(NULLIF(TRIM(C_EXT_3), ''), '')
                    )
                WHEN NULLIF(TRIM(C_AREA_3), '') IS NULL
                 AND NULLIF(TRIM(C_LOCAL_3), '') IS NOT NULL
                    THEN CONCAT(
                        TRIM(C_LOCAL_3),
                        COALESCE(NULLIF(TRIM(C_EXT_3), ''), '')
                    )
                ELSE CAST(NULL AS STRING)
            END AS Phone3,
            NULLIF(TRIM(C_EMAIL_1), '') AS Email1,
            NULLIF(TRIM(C_EMAIL_2), '') AS Email2,
            TRIM(C_LCL_TX_ID) AS LocalTaxID,
            TRIM(C_NAT_TX_ID) AS NationalTaxID,
            ROW_NUMBER() OVER (
                PARTITION BY CAST(TRIM(C_ID) AS BIGINT)
                ORDER BY CAST(TRIM(CDC_DSN) AS BIGINT) DESC
            ) AS rn_cust
        FROM stg_Customer
    ),
    customer_dedup_latest AS (
        SELECT *
        FROM customer_dedup
        WHERE rn_cust = 1
    ),
    customer_file_changes AS (
        SELECT
            cd.CustomerID,
            cd.TaxID,
            st.ST_NAME AS Status,
            cd.LastName,
            cd.FirstName,
            cd.MiddleInitial,
            cd.Gender,
            cd.Tier,
            cd.DOB,
            cd.AddressLine1,
            cd.AddressLine2,
            cd.PostalCode,
            cd.City,
            cd.StateProv,
            cd.Country,
            cd.Phone1,
            cd.Phone2,
            cd.Phone3,
            cd.Email1,
            cd.Email2,
            nat_tx.TX_NAME AS NationalTaxRateDesc,
            nat_tx.TX_RATE AS NationalTaxRate,
            lcl_tx.TX_NAME AS LocalTaxRateDesc,
            lcl_tx.TX_RATE AS LocalTaxRate,
            p.AgencyID,
            p.CreditRating,
            p.NetWorth,
            p.MarketingNameplate
        FROM customer_dedup_latest cd
        JOIN StatusType st
            ON cd.StatusID = TRIM(st.ST_ID)
        LEFT JOIN TaxRate nat_tx
            ON cd.NationalTaxID = TRIM(nat_tx.TX_ID)
        LEFT JOIN TaxRate lcl_tx
            ON cd.LocalTaxID = TRIM(lcl_tx.TX_ID)
        LEFT JOIN stg_prospect_latest p
            ON UPPER(cd.LastName) = p.LastNameUpper
           AND UPPER(cd.FirstName) = p.FirstNameUpper
           AND UPPER(cd.AddressLine1) = p.AddressLine1Upper
           AND UPPER(COALESCE(cd.AddressLine2, '')) = p.AddressLine2Upper
           AND UPPER(cd.PostalCode) = p.PostalCodeUpper
    ),
    prospect_only_changes AS (
        SELECT
            c.CustomerID,
            c.TaxID,
            c.Status,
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
            c.NationalTaxRateDesc,
            c.NationalTaxRate,
            c.LocalTaxRateDesc,
            c.LocalTaxRate,
            p.AgencyID,
            p.CreditRating,
            p.NetWorth,
            p.MarketingNameplate
        FROM DimCustomer c
        LEFT ANTI JOIN customer_dedup_latest cd
            ON c.CustomerID = cd.CustomerID
        LEFT JOIN stg_prospect_latest p
            ON UPPER(c.LastName) = p.LastNameUpper
           AND UPPER(c.FirstName) = p.FirstNameUpper
           AND UPPER(c.AddressLine1) = p.AddressLine1Upper
           AND UPPER(COALESCE(c.AddressLine2, '')) = p.AddressLine2Upper
           AND UPPER(c.PostalCode) = p.PostalCodeUpper
        WHERE c.IsCurrent = TRUE
          AND NOT (
              c.AgencyID <=> p.AgencyID
              AND c.CreditRating <=> p.CreditRating
              AND c.NetWorth <=> p.NetWorth
              AND c.MarketingNameplate <=> p.MarketingNameplate
          )
    ),
    combined_changes AS (
        SELECT * FROM customer_file_changes
        UNION ALL
        SELECT * FROM prospect_only_changes
    ),
    max_sk AS (
        SELECT COALESCE(MAX(SK_CustomerID), 0) AS max_sk
        FROM DimCustomer
    ),
    new_versions AS (
        SELECT
            CAST(ms.max_sk + ROW_NUMBER() OVER (ORDER BY cc.CustomerID) AS BIGINT) AS SK_CustomerID,
            cc.*,
            TRUE AS IsCurrent,
            bm.BatchID,
            bm.BatchDate AS EffectiveDate,
            DATE('9999-12-31') AS EndDate
        FROM combined_changes cc
        CROSS JOIN max_sk ms
        CROSS JOIN batch_meta bm
    ),
    merge_source AS (
        SELECT
            CAST(NULL AS BIGINT) AS merge_key,
            nv.*
        FROM new_versions nv
        UNION ALL
        SELECT
            nv.CustomerID AS merge_key,
            nv.*
        FROM new_versions nv
        JOIN DimCustomer existing
            ON existing.IsCurrent = TRUE
           AND existing.CustomerID = nv.CustomerID
    )
    SELECT * FROM merge_source
) AS source
ON target.CustomerID = source.merge_key
AND target.IsCurrent = TRUE
WHEN MATCHED THEN UPDATE SET
    target.IsCurrent = FALSE,
    target.EndDate = source.EffectiveDate
WHEN NOT MATCHED THEN INSERT (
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
) VALUES (
    source.SK_CustomerID,
    source.CustomerID,
    source.TaxID,
    source.Status,
    source.LastName,
    source.FirstName,
    source.MiddleInitial,
    source.Gender,
    source.Tier,
    source.DOB,
    source.AddressLine1,
    source.AddressLine2,
    source.PostalCode,
    source.City,
    source.StateProv,
    source.Country,
    source.Phone1,
    source.Phone2,
    source.Phone3,
    source.Email1,
    source.Email2,
    source.NationalTaxRateDesc,
    source.NationalTaxRate,
    source.LocalTaxRateDesc,
    source.LocalTaxRate,
    source.AgencyID,
    source.CreditRating,
    source.NetWorth,
    source.MarketingNameplate,
    source.IsCurrent,
    source.BatchID,
    source.EffectiveDate,
    source.EndDate
);

-- Spec 4.6.4.4: Log an Alert in DImessages for Customer.txt rows (I or U) whose C_TIER is missing or not in (1, 2, 3).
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
    'DimCustomer' AS MessageSource,
    'Invalid customer tier' AS MessageText,
    'Alert' AS MessageType,
    CONCAT('C_ID = ', CAST(TRIM(c.C_ID) AS BIGINT), ', C_TIER = ', COALESCE(TRIM(c.C_TIER), '')) AS MessageData
FROM stg_Customer c
CROSS JOIN (
    SELECT BatchID
    FROM stg_batch_meta
    LIMIT 1
) bm
WHERE c.C_TIER IS NULL
   OR TRIM(c.C_TIER) NOT IN ('1', '2', '3');

-- Spec 4.6.4.5: Log an Alert in DImessages for Customer.txt rows (I or U) whose DOB is over 100 years old or in the future relative to BatchDate.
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
    'DimCustomer' AS MessageSource,
    'DOB out of range' AS MessageText,
    'Alert' AS MessageType,
    CONCAT('C_ID = ', CAST(TRIM(c.C_ID) AS BIGINT), ', C_DOB = ', TRIM(c.C_DOB)) AS MessageData
FROM stg_Customer c
CROSS JOIN (
    SELECT BatchID, BatchDate
    FROM stg_batch_meta
    LIMIT 1
) bm
WHERE CAST(TRIM(c.C_DOB) AS DATE) < ADD_MONTHS(bm.BatchDate, -1200)
   OR CAST(TRIM(c.C_DOB) AS DATE) > bm.BatchDate;
