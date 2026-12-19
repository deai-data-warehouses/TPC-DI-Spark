CREATE TABLE IF NOT EXISTS DimCompany (
    SK_CompanyID BIGINT NOT NULL,
    CompanyID STRING NOT NULL,
    Status STRING NOT NULL,
    Name STRING NOT NULL,
    Industry STRING NOT NULL,
    SPrating STRING,
    isLowGrade BOOLEAN,
    CEO STRING NOT NULL,
    AddressLine1 STRING,
    AddressLine2 STRING,
    PostalCode STRING NOT NULL,
    City STRING NOT NULL,
    StateProv STRING NOT NULL,
    Country STRING,
    Description STRING NOT NULL,
    FoundingDate DATE,
    IsCurrent BOOLEAN NOT NULL,
    BatchID INT NOT NULL,
    EffectiveDate DATE NOT NULL,
    EndDate DATE NOT NULL
)
USING PARQUET;