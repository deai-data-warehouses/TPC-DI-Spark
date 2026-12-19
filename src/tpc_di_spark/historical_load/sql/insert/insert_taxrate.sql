INSERT INTO TaxRate (
    TX_ID,
    TX_NAME,
    TX_RATE
)
SELECT
    TX_ID,
    TX_NAME,
    CAST(TX_RATE AS DECIMAL(6, 5))
FROM stg_TaxRate;
