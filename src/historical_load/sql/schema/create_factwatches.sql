CREATE TABLE IF NOT EXISTS FactWatches (
    SK_CustomerID BIGINT NOT NULL,
    SK_SecurityID BIGINT NOT NULL,
    SK_DateID_DatePlaced INT NOT NULL,
    SK_DateID_DateRemoved INT,
    BatchID INT NOT NULL
)
USING DELTA;
