CREATE TABLE Events (
     PRIMARY KEY (id, version) NOT ENFORCED,
     WATERMARK FOR `ts` AS `ts` - INTERVAL '0.001' SECOND
) WITH (
    'flexible-json.timestamp-format.standard' = 'ISO-8601',
    'source.monitor-interval' = '1 sec'
) LIKE `events.jsonl`;
