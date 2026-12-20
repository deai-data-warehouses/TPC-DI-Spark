INSERT INTO DimTime (
    SK_TimeID,
    TimeValue,
    HourID,
    HourDesc,
    MinuteID,
    MinuteDesc,
    SecondID,
    SecondDesc,
    MarketHoursFlag,
    OfficeHoursFlag
)
SELECT
    CAST(SK_TimeID AS INT),
    TimeValue,
    CAST(HourID AS INT),
    HourDesc,
    CAST(MinuteID AS INT),
    MinuteDesc,
    CAST(SecondID AS INT),
    SecondDesc,
    CAST(MarketHoursFlag AS BOOLEAN),
    CAST(OfficeHoursFlag AS BOOLEAN)
FROM stg_Time;
