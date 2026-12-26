-- With `input_format_parquet_skip_columns_with_unsupported_types_in_schema_inference`, a map whose key has an
-- unsupported type is skipped as a whole, and the columns after it are still inferred and read.

SET engine_file_truncate_on_insert = 1;

-- T1: a `UInt8` map key whose physical type in the footer is DOUBLE instead of INT32 (compact protocol: `type` 1 -> 5).
INSERT INTO FUNCTION file(currentDatabase() || '_05837_key_plain.parquet')
SELECT map((number + 1)::UInt8, number + 10) AS m, number + 100 AS x FROM numbers(2);
INSERT INTO FUNCTION file(currentDatabase() || '_05837_key.parquet', RawBLOB)
SELECT replaceAll(raw, unhex('150225001803') || 'key', unhex('150A25001803') || 'key')
FROM file(currentDatabase() || '_05837_key_plain.parquet', RawBLOB, 'raw String');
SELECT countSubstrings(raw, unhex('150A25001803') || 'key') FROM file(currentDatabase() || '_05837_key.parquet', RawBLOB, 'raw String');

-- T2: the same map inside a tuple, inside an array, as the key of another map; and the same patch on a map value.
INSERT INTO FUNCTION file(currentDatabase() || '_05837_nested_plain.parquet')
SELECT
    CAST(tuple(map((number + 1)::UInt8, number + 10), number + 20), 'Tuple(m Map(UInt8, UInt64), y UInt64)') AS t,
    [map((number + 1)::UInt8, number + 30)] AS a,
    map(map((number + 1)::UInt8, number + 40), number + 50) AS mm,
    map(number + 60, (number + 1)::UInt8) AS v,
    number + 100 AS x
FROM numbers(2);
INSERT INTO FUNCTION file(currentDatabase() || '_05837_nested.parquet', RawBLOB)
SELECT replaceAll(replaceAll(raw, unhex('150225001803') || 'key', unhex('150A25001803') || 'key'),
    unhex('150225001805') || 'value', unhex('150A25001805') || 'value')
FROM file(currentDatabase() || '_05837_nested_plain.parquet', RawBLOB, 'raw String');
SELECT countSubstrings(raw, unhex('150A25001803') || 'key'), countSubstrings(raw, unhex('150A25001805') || 'value')
FROM file(currentDatabase() || '_05837_nested.parquet', RawBLOB, 'raw String');

SET input_format_parquet_skip_columns_with_unsupported_types_in_schema_inference = 1;

DESCRIBE file(currentDatabase() || '_05837_key.parquet');
SELECT * FROM file(currentDatabase() || '_05837_key.parquet') ORDER BY x;
DESCRIBE file(currentDatabase() || '_05837_nested.parquet');
SELECT * FROM file(currentDatabase() || '_05837_nested.parquet') ORDER BY x;
