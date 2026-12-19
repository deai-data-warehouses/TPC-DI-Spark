CREATE TABLE IF NOT EXISTS DimDate (
    SK_DateID INT NOT NULL,
    DateValue DATE NOT NULL,
    DateDesc STRING NOT NULL,
    CalendarYearID INT NOT NULL,
    CalendarYearDesc STRING NOT NULL,
    CalendarQtrID INT NOT NULL,
    CalendarQtrDesc STRING NOT NULL,
    CalendarMonthID INT NOT NULL,
    CalendarMonthDesc STRING NOT NULL,
    CalendarWeekID INT NOT NULL,
    CalendarWeekDesc STRING NOT NULL,
    DayOfWeekNum INT NOT NULL,
    DayOfWeekDesc STRING NOT NULL,
    FiscalYearID INT NOT NULL,
    FiscalYearDesc STRING NOT NULL,
    FiscalQtrID INT NOT NULL,
    FiscalQtrDesc STRING NOT NULL,
    HolidayFlag BOOLEAN NOT NULL
)
USING PARQUET;
