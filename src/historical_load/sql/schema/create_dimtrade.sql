CREATE TABLE IF NOT EXISTS DimTrade (
    TradeID BIGINT NOT NULL,
    SK_BrokerID BIGINT,
    SK_CreateDateID INT NOT NULL,
    SK_CreateTimeID INT NOT NULL,
    SK_CloseDateID INT,
    SK_CloseTimeID INT,
    Status STRING NOT NULL,
    Type STRING NOT NULL,
    CashFlag BOOLEAN NOT NULL,
    SK_SecurityID BIGINT NOT NULL,
    SK_CompanyID BIGINT NOT NULL,
    Quantity INT NOT NULL,
    BidPrice DECIMAL(8,2) NOT NULL,
    SK_CustomerID BIGINT NOT NULL,
    SK_AccountID BIGINT NOT NULL,
    ExecutedBy STRING NOT NULL,
    TradePrice DECIMAL(8,2),
    Fee DECIMAL(10,2),
    Commission DECIMAL(10,2),
    Tax DECIMAL(10,2),
    BatchID INT NOT NULL
)
USING PARQUET;
