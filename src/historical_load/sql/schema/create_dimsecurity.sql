CREATE TABLE IF NOT EXISTS DimSecurity (
    SK_SecurityID BIGINT NOT NULL,
    Symbol STRING NOT NULL,
    Issue STRING NOT NULL,
    Status STRING NOT NULL,
    Name STRING NOT NULL,
    ExchangeID STRING NOT NULL,
    SK_CompanyID BIGINT NOT NULL,
    SharesOutstanding BIGINT NOT NULL,
    FirstTrade DATE NOT NULL,
    FirstTradeOnExchange DATE NOT NULL,
    Dividend DECIMAL(10,2) NOT NULL,
    IsCurrent BOOLEAN NOT NULL,
    BatchID INT NOT NULL,
    EffectiveDate DATE NOT NULL,
    EndDate DATE NOT NULL
)
USING PARQUET;
