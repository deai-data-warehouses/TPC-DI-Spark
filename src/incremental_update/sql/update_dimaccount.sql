-- Spec 4.6.1, 4.4.1.5, 4.4.1.6.1-3: DimAccount Incremental Update (Batch 2+).
-- Consolidates Account.txt events (latest CDC_DSN per AccountID) and cascaded
-- updates from DimCustomer (including Customer.txt and Prospect-driven changes)
-- into at most one SCD Type 2 version per AccountID per batch.
MERGE INTO DimAccount AS target
USING (
    WITH batch_meta AS (
        -- One row table
        SELECT BatchID, BatchDate
        FROM stg_batch_meta
        LIMIT 1
    ),
    account_dedup AS (
        SELECT
            CAST(TRIM(CA_ID) AS BIGINT) AS AccountID,
            CAST(TRIM(CA_B_ID) AS INT) AS BrokerID,
            CAST(TRIM(CA_C_ID) AS BIGINT) AS CustomerID,
            NULLIF(TRIM(CA_NAME), '') AS AccountDesc,
            TRY_CAST(NULLIF(TRIM(CA_TAX_ST), '') AS INT) AS TaxStatus,
            TRIM(CA_ST_ID) AS StatusID,
            ROW_NUMBER() OVER (
                PARTITION BY CAST(TRIM(CA_ID) AS BIGINT)
                ORDER BY CAST(TRIM(CDC_DSN) AS BIGINT) DESC
            ) AS rn_acct
        FROM stg_Account
    ),
    account_dedup_latest AS (
        SELECT *
        FROM account_dedup
        WHERE rn_acct = 1
    ),
    account_file_changes AS (
        SELECT
            ad.AccountID,
            db.SK_BrokerID,
            dc.SK_CustomerID,
            CASE
                WHEN dc.Status = 'Inactive' THEN 'Inactive'
                ELSE st.ST_NAME
            END AS Status,
            ad.AccountDesc,
            ad.TaxStatus
        FROM account_dedup_latest ad
        JOIN DimBroker db
            ON ad.BrokerID = db.BrokerID
           AND db.IsCurrent = TRUE
        JOIN DimCustomer dc
            ON ad.CustomerID = dc.CustomerID
           AND dc.IsCurrent = TRUE
        JOIN StatusType st
            ON ad.StatusID = TRIM(st.ST_ID)
    ),
    customer_cascade_changes AS (
        -- El caso que contemplamos con esto es el siguiente: un cliente se
        -- actualiza en DimCustomer (a partir de Customer.txt). Esto hace que se
        -- cambie cuál es el current SK_CustomerID para ese CustomerID. Si hay
        -- cuentas asociadas a ese cliente, debemos actualizar el SK_CustomerID
        -- de esas cuentas para que apunten al nuevo SK_CustomerID. Además, si
        -- el cliente se vuelve Inactive, debemos propagar ese cambio a las
        -- cuentas asociadas, para que también se vuelvan Inactive.
        SELECT
            a.AccountID,
            a.SK_BrokerID,
            curr_c.SK_CustomerID,
            CASE
                WHEN curr_c.Status = 'Inactive' THEN 'Inactive'
                ELSE a.Status
            END AS Status,
            a.AccountDesc,
            a.TaxStatus
        FROM DimAccount a
        LEFT ANTI JOIN account_dedup_latest ad
            -- Me quedo con las cuentas de DimAccount que no aparecieron en el
            -- archivo de cuentas (Account.txt) de este batch. Esas son las que
            -- podrían haber sufrido cambios por cascada desde DimCustomer.
            -- LEFT ANTI JOIN = "todas las filas de la izquierda que no tienen match en la derecha"
            ON a.AccountID = ad.AccountID
        JOIN DimCustomer prev_c
            ON a.SK_CustomerID = prev_c.SK_CustomerID
        JOIN DimCustomer curr_c
            ON prev_c.CustomerID = curr_c.CustomerID
           AND curr_c.IsCurrent = TRUE
        WHERE a.IsCurrent = TRUE
          AND a.SK_CustomerID <> curr_c.SK_CustomerID
    ),
    combined_changes AS (
        SELECT * FROM account_file_changes
        UNION ALL
        SELECT * FROM customer_cascade_changes
    ),
    max_sk AS (
        -- One row table
        SELECT COALESCE(MAX(SK_AccountID), 0) AS max_sk
        FROM DimAccount
    ),
    new_versions AS (
        SELECT
            CAST(ms.max_sk + ROW_NUMBER() OVER (ORDER BY cc.AccountID) AS BIGINT) AS SK_AccountID,
            cc.AccountID,
            cc.SK_BrokerID,
            cc.SK_CustomerID,
            cc.Status,
            cc.AccountDesc,
            cc.TaxStatus,
            TRUE AS IsCurrent,
            bm.BatchID,
            bm.BatchDate AS EffectiveDate,
            DATE('9999-12-31') AS EndDate
        FROM combined_changes cc
        -- CROSS JOIN = cartesian product. As max_sk and batch_meta are one-row
        -- tables, this will just add those values to each row of
        -- combined_changes.
        CROSS JOIN max_sk ms
        CROSS JOIN batch_meta bm
    ),
    merge_source AS (
        SELECT
            -- Haciendo merge_key NULL para las filas nuevas, así no hacen match
            -- con ninguna fila existente en DimAccount y se insertan como
            -- nuevas.
            CAST(NULL AS BIGINT) AS merge_key,
            nv.*
        FROM new_versions nv
        UNION ALL
        SELECT
            -- Para las filas existentes, el merge_key es el AccountID, así
            -- hacen match con la fila correspondiente en DimAccount y se
            -- actualizan.
            nv.AccountID AS merge_key,
            nv.*
        FROM new_versions nv
        JOIN DimAccount existing
            ON existing.IsCurrent = TRUE
           AND existing.AccountID = nv.AccountID
        -- El UNION ALL va a generar duplicados para las cuentas que ya existían
        -- en DimAccount y que también tienen cambios en este batch. Una
        -- repetición va a ser con merge_key en NULL (para insertarla como nueva
        -- versión) y otra va a ser con merge_key en el AccountID (para
        -- actualizar la versión existente)
    )
    SELECT * FROM merge_source
) AS source
ON target.AccountID = source.merge_key
AND target.IsCurrent = TRUE
WHEN MATCHED THEN UPDATE SET
    target.IsCurrent = FALSE,
    target.EndDate = source.EffectiveDate
WHEN NOT MATCHED THEN INSERT (
    SK_AccountID,
    AccountID,
    SK_BrokerID,
    SK_CustomerID,
    Status,
    AccountDesc,
    TaxStatus,
    IsCurrent,
    BatchID,
    EffectiveDate,
    EndDate
) VALUES (
    source.SK_AccountID,
    source.AccountID,
    source.SK_BrokerID,
    source.SK_CustomerID,
    source.Status,
    source.AccountDesc,
    source.TaxStatus,
    source.IsCurrent,
    source.BatchID,
    source.EffectiveDate,
    source.EndDate
);
