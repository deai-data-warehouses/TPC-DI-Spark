CREATE TABLE IF NOT EXISTS DimAccount (
    SK_AccountID BIGINT NOT NULL,
    AccountID BIGINT NOT NULL,
    SK_BrokerID BIGINT NOT NULL,
    SK_CustomerID BIGINT NOT NULL,
    Status STRING NOT NULL,
    AccountDesc STRING,
    TaxStatus INT,
    IsCurrent BOOLEAN NOT NULL,
    BatchID INT NOT NULL,
    EffectiveDate DATE NOT NULL,
    EndDate DATE NOT NULL
)
USING DELTA;
