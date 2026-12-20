CREATE TABLE IF NOT EXISTS DImessages (
    MessageDateAndTime TIMESTAMP NOT NULL,
    BatchID INT NOT NULL,
    MessageSource STRING,
    MessageText STRING NOT NULL,
    MessageType STRING NOT NULL,
    MessageData STRING
)
USING PARQUET;
