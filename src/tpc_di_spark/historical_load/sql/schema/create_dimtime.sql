CREATE TABLE IF NOT EXISTS DimTime (
    SK_TimeID INT NOT NULL,
    TimeValue STRING NOT NULL,
    HourID INT NOT NULL,
    HourDesc STRING NOT NULL,
    MinuteID INT NOT NULL,
    MinuteDesc STRING NOT NULL,
    SecondID INT NOT NULL,
    SecondDesc STRING NOT NULL,
    MarketHoursFlag BOOLEAN,
    OfficeHoursFlag BOOLEAN
)
USING PARQUET;
