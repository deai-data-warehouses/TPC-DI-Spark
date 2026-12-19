INSERT INTO DimBroker (
    SK_BrokerID,
    BrokerID,
    ManagerID,
    FirstName,
    LastName,
    MiddleInitial,
    Branch,
    Office,
    Phone,
    IsCurrent,
    BatchID,
    EffectiveDate,
    EndDate
)
SELECT
    CAST(ROW_NUMBER() OVER (ORDER BY CAST(hr.EmployeeID AS INT)) AS BIGINT) AS SK_BrokerID,
    CAST(hr.EmployeeID AS INT) AS BrokerID,
    CAST(hr.ManagerID AS INT) AS ManagerID,
    hr.EmployeeFirstName AS FirstName,
    hr.EmployeeLastName AS LastName,
    NULLIF(TRIM(hr.EmployeeMI), '') AS MiddleInitial,
    NULLIF(TRIM(hr.EmployeeBranch), '') AS Branch,
    NULLIF(TRIM(hr.EmployeeOffice), '') AS Office,
    NULLIF(TRIM(hr.EmployeePhone), '') AS Phone,
    TRUE AS IsCurrent,
    1 AS BatchID,
    (SELECT MIN(DateValue) FROM DimDate) AS EffectiveDate,
    DATE('9999-12-31') AS EndDate
FROM stg_HR hr
WHERE CAST(hr.EmployeeJobCode AS INT) = 314;
