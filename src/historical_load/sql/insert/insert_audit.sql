-- Load DIGen ground-truth *_audit.csv records from the stg_audit temporary view.
-- Uses NULLIF(TRIM(...), '') before casting nullable numeric/date fields under Spark ANSI mode.
INSERT INTO Audit (
    DataSet,
    BatchID,
    Date,
    Attribute,
    Value,
    DValue
)
SELECT
    TRIM(DataSet) AS DataSet,
    CAST(NULLIF(TRIM(BatchID), '') AS INT) AS BatchID,
    CAST(NULLIF(TRIM(Date), '') AS DATE) AS Date,
    TRIM(Attribute) AS Attribute,
    CAST(NULLIF(TRIM(Value), '') AS BIGINT) AS Value,
    CAST(NULLIF(TRIM(DValue), '') AS DECIMAL(20,5)) AS DValue
FROM stg_audit;
