-- TPC-DI Table 3.2.18: Audit table holding DIGen ground-truth statistics.
-- DValue uses DECIMAL(20,5) instead of DECIMAL(15,5) because Generator_audit.csv
-- includes ONE_YEAR_IN_MILLISECONDS = 31557600000 (11 integer digits).
CREATE TABLE IF NOT EXISTS Audit (
    DataSet STRING NOT NULL,
    BatchID INT,
    Date DATE,
    Attribute STRING NOT NULL,
    Value BIGINT,
    DValue DECIMAL(20,5)
)
USING PARQUET;
