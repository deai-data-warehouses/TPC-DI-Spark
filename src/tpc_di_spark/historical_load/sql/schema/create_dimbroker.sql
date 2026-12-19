CREATE TABLE IF NOT EXISTS DimBroker (
    SK_BrokerID BIGINT NOT NULL,
    BrokerID INT NOT NULL,
    ManagerID INT,
    FirstName STRING NOT NULL,
    LastName STRING NOT NULL,
    MiddleInitial STRING,
    Branch STRING,
    Office STRING,
    Phone STRING,
    IsCurrent BOOLEAN NOT NULL,
    BatchID INT NOT NULL,
    EffectiveDate DATE NOT NULL,
    EndDate DATE NOT NULL
)
USING PARQUET;
