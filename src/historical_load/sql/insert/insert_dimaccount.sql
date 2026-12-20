-- Eventos que ya son de accounts: NEW, ADDACCT, UPDACCT, CLOSEACCT
-- Para cada cuenta, necesito:
--  - El AccountID (sale de Customer.Account.CA_ID)
--  - El TaxStatus (sale de Customer.Account.CA_TAX_ST)
--  - El CustomerID (sale de Customer.C_ID)
--  - El BrokerID (sale de Customer.Account.CA_B_ID)
WITH cte_accounts AS (
    SELECT
        TRIM(Customer.C_ID) AS CustomerID,
        TRIM(acct.CA_ID) AS AccountID,
        TRIM(acct.CA_TAX_ST) AS TaxStatus,
        TRIM(acct.CA_B_ID) AS BrokerID,
        acct.CA_NAME AS AccountDesc,
        ActionType,
        TO_TIMESTAMP(ActionTS) AS ActionTS,
        ActionSeq
    FROM stg_customermgmt
    LATERAL VIEW explode(Customer.Account) AS acct
    WHERE ActionType IN ('NEW', 'ADDACCT', 'UPDACCT', 'CLOSEACCT')
),
-- Una fila por cuenta: a qué cliente pertenece y desde cuándo existe.
-- Se usa para expandir UPDCUST/INACT a las cuentas que el cliente tenía en ese
-- momento ("held by" = creada antes del evento, sin importar si está cerrada).
cust_accounts AS (
    SELECT
        CustomerID,
        AccountID,
        ActionTS AS AccountCreatedTS,
        ActionSeq AS AccountCreatedSeq
    FROM (
        SELECT
            CustomerID,
            AccountID,
            ActionTS,
            ActionSeq,
            ROW_NUMBER() OVER (
                PARTITION BY AccountID
                ORDER BY ActionTS ASC, ActionSeq ASC
            ) AS rn
        FROM cte_accounts
    )
    WHERE rn = 1
),
-- Eventos que son de accounts pero que están dentro de los eventos de clientes:
-- UPDCUST e INACT
-- Lo único que hay que cambiar acá es el SK_CustomerID
-- Mismas columnas y en el mismo orden que cte_accounts, para poder hacer UNION ALL.
-- Los campos de la cuenta van NULL: este evento no los informa, se heredan del
-- evento anterior de la cuenta.
cte_custs AS (
    SELECT
        TRIM(cm.Customer.C_ID) AS CustomerID,
        ca.AccountID AS AccountID,
        CAST(NULL AS STRING) AS TaxStatus,
        CAST(NULL AS STRING) AS BrokerID,
        CAST(NULL AS STRING) AS AccountDesc,
        CASE cm.ActionType
            WHEN 'UPDCUST' THEN 'UPDACCT'
            WHEN 'INACT' THEN 'CLOSEACCT'
        END AS ActionType,
        TO_TIMESTAMP(cm.ActionTS) AS ActionTS,
        cm.ActionSeq AS ActionSeq
    FROM cust_accounts ca JOIN stg_customermgmt cm
        ON ca.CustomerID = TRIM(cm.Customer.C_ID)
       AND (
           ca.AccountCreatedTS < TO_TIMESTAMP(cm.ActionTS)
           OR (
               ca.AccountCreatedTS = TO_TIMESTAMP(cm.ActionTS)
               AND ca.AccountCreatedSeq < cm.ActionSeq
           )
       )
    WHERE cm.ActionType IN ('UPDCUST', 'INACT')
),
-- Todos los eventos de cuenta juntos, vengan de acciones de cuenta o de cliente.
-- No se ordena acá: el orden de una CTE no se garantiza, se define en cada ventana.
account_events AS (
    SELECT * FROM cte_accounts
    UNION ALL
    SELECT * FROM cte_custs
),
-- Rellena los campos que el evento no informa con el último valor conocido de la cuenta.
-- NULL = el elemento no vino (se hereda); '' = vino vacío (<Element />, pasa a NULL).
-- Por eso el NULLIF va afuera del LAST_VALUE: el '' tiene que viajar hacia adelante
-- como un valor y recién al final convertirse en NULL.
-- Status se rellena igual: solo NEW/ADDACCT ('Active') y CLOSEACCT ('Inactive') lo fijan
-- (mismos valores que StatusType.ST_NAME y que espera tpcdi_audit.sql);
-- UPDACCT devuelve NULL en el CASE y por lo tanto hereda el Status anterior.
complete_events AS (
    SELECT
        CustomerID,
        AccountID,
        NULLIF(LAST_VALUE(BrokerID, TRUE) OVER w, '') AS BrokerID,
        NULLIF(LAST_VALUE(TaxStatus, TRUE) OVER w, '') AS TaxStatus,
        NULLIF(LAST_VALUE(AccountDesc, TRUE) OVER w, '') AS AccountDesc,
        LAST_VALUE(
            CASE ActionType
                WHEN 'NEW' THEN 'Active'
                WHEN 'ADDACCT' THEN 'Active'
                WHEN 'CLOSEACCT' THEN 'Inactive'
            END,
            TRUE
        ) OVER w AS Status,
        ActionType,
        ActionTS,
        ActionSeq
    FROM account_events
    WINDOW w AS (
        PARTITION BY AccountID
        ORDER BY ActionTS, ActionSeq
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    )
),
-- Spec 4.4.1.5: a lo sumo una versión por cuenta por día. Como los valores ya están
-- rellenados, el último evento del día tiene el estado acumulado de todo el día:
-- quedarse con esa fila no pierde información. Si dos eventos tienen el mismo ActionTS,
-- el desempate usa el orden de aparición en CustomerMgmt.xml (ActionSeq).
daily_events AS (
    SELECT *
    FROM (
        SELECT
            *,
            ROW_NUMBER() OVER (
                PARTITION BY AccountID, CAST(ActionTS AS DATE)
                ORDER BY ActionTS DESC, ActionSeq DESC
            ) AS rn
        FROM complete_events
    )
    WHERE rn = 1
),
-- Spec 4.4.1: EffectiveDate = fecha del evento; EndDate = EffectiveDate de la versión
-- siguiente de la cuenta (o 9999-12-31 si es la última); IsCurrent = es la última.
account_versions AS (
    SELECT
        CustomerID,
        AccountID,
        BrokerID,
        TaxStatus,
        AccountDesc,
        Status,
        CAST(ActionTS AS DATE) AS EffectiveDate,
        COALESCE(
            LEAD(CAST(ActionTS AS DATE)) OVER (PARTITION BY AccountID ORDER BY ActionTS, ActionSeq),
            DATE('9999-12-31')
        ) AS EndDate,
        LEAD(ActionTS) OVER (PARTITION BY AccountID ORDER BY ActionTS, ActionSeq) IS NULL AS IsCurrent
    FROM daily_events
)
INSERT INTO DimAccount (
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
)
-- Los SKs de DimCustomer y DimBroker se buscan por la versión vigente en la
-- EffectiveDate de la cuenta, con intervalo semiabierto [EffectiveDate, EndDate)
-- (rationale de 4.4.1.2). Así, el día de un cambio matchea solo la versión nueva
-- ("after it has been updated") y nunca la que vence ese mismo día.
SELECT
    CAST(ROW_NUMBER() OVER (ORDER BY CAST(av.AccountID AS BIGINT), av.EffectiveDate) AS BIGINT) AS SK_AccountID,
    CAST(av.AccountID AS BIGINT) AS AccountID,
    db.SK_BrokerID,
    dc.SK_CustomerID,
    av.Status,
    av.AccountDesc,
    CAST(av.TaxStatus AS INT) AS TaxStatus,
    av.IsCurrent,
    1 AS BatchID,
    av.EffectiveDate,
    av.EndDate
FROM account_versions av
JOIN DimCustomer dc
    ON CAST(av.CustomerID AS BIGINT) = dc.CustomerID
   AND dc.EffectiveDate <= av.EffectiveDate
   AND av.EffectiveDate < dc.EndDate
JOIN DimBroker db
    ON CAST(av.BrokerID AS INT) = db.BrokerID
   AND db.EffectiveDate <= av.EffectiveDate
   AND av.EffectiveDate < db.EndDate;
