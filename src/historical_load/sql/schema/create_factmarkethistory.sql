CREATE TABLE IF NOT EXISTS FactMarketHistory (
    SK_SecurityID BIGINT NOT NULL,
    SK_CompanyID BIGINT NOT NULL,
    SK_DateID INT NOT NULL,
    PERatio DECIMAL(10,2),
    Yield DECIMAL(5,2) NOT NULL,
    FiftyTwoWeekHigh DECIMAL(8,2) NOT NULL,
    SK_FiftyTwoWeekHighDate INT NOT NULL,
    FiftyTwoWeekLow DECIMAL(8,2) NOT NULL,
    SK_FiftyTwoWeekLowDate INT NOT NULL,
    ClosePrice DECIMAL(8,2) NOT NULL,
    DayHigh DECIMAL(8,2) NOT NULL,
    DayLow DECIMAL(8,2) NOT NULL,
    Volume BIGINT NOT NULL,
    BatchID INT NOT NULL
)
USING PARQUET;
