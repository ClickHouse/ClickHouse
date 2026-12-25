SET engine_file_truncate_on_insert = 1;

INSERT INTO FUNCTION file(currentDatabase() || '/06323/p="hello"/data.jsonl', JSONEachRow) SELECT 1 AS rid;
INSERT INTO FUNCTION file(currentDatabase() || '/06323/p=hello/data.jsonl', JSONEachRow) SELECT 2 AS rid;
INSERT INTO FUNCTION file(currentDatabase() || '/06323/p=he"llo/data.jsonl', JSONEachRow) SELECT 3 AS rid;

SET use_hive_partitioning = 1;

SELECT rid, p
FROM file(currentDatabase() || '/06323/p=*/data.jsonl', JSONEachRow, 'rid UInt64, p String')
ORDER BY rid;

SELECT rid
FROM file(currentDatabase() || '/06323/p=*/data.jsonl', JSONEachRow, 'rid UInt64, p String')
WHERE p = '"hello"';

SELECT rid
FROM file(currentDatabase() || '/06323/p=*/data.jsonl', JSONEachRow, 'rid UInt64, p String')
WHERE p = 'hello';
