CREATE TABLE Readings (
    WATERMARK FOR `ts` AS `ts` - INTERVAL '0.001' SECOND
) LIKE `readings.jsonl`;
