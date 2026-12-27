-- Tags: no-fasttest
-- no-fasttest: Parquet support is not built in fast-test images

-- Plain-encoded booleans are unpacked from bits, by 8 at a time, also in the reads after the first one of a page.
-- The last bytes of a page are unpacked one bit at a time. Small blocks make the reads start in the middle of a byte.

INSERT INTO FUNCTION file(currentDatabase() || '_parquet_bool.parquet', Parquet, 'n UInt64, b Bool')
SELECT number, sipHash64(number) % 3 = 0 FROM numbers(10007)
SETTINGS engine_file_truncate_on_insert = 1;

SELECT count(), countIf(b != (sipHash64(n) % 3 = 0)), sum(b) = (SELECT countIf(sipHash64(number) % 3 = 0) FROM numbers(10007))
FROM file(currentDatabase() || '_parquet_bool.parquet', Parquet, 'n UInt64, b Bool')
SETTINGS max_block_size = 1001, input_format_parquet_max_block_size = 1001;

SELECT count(), countIf(b != (sipHash64(n) % 3 = 0))
FROM file(currentDatabase() || '_parquet_bool.parquet', Parquet, 'n UInt64, b Bool')
SETTINGS max_block_size = 65536, input_format_parquet_max_block_size = 65536;

-- Pages of 1, 8 and 13 bytes.
INSERT INTO FUNCTION file(currentDatabase() || '_parquet_bool_1.parquet', Parquet, 'n UInt64, b Bool')
SELECT number, sipHash64(number) % 3 = 0 FROM numbers(1) SETTINGS engine_file_truncate_on_insert = 1;
INSERT INTO FUNCTION file(currentDatabase() || '_parquet_bool_63.parquet', Parquet, 'n UInt64, b Bool')
SELECT number, sipHash64(number) % 3 = 0 FROM numbers(63) SETTINGS engine_file_truncate_on_insert = 1;
INSERT INTO FUNCTION file(currentDatabase() || '_parquet_bool_100.parquet', Parquet, 'n UInt64, b Bool')
SELECT number, sipHash64(number) % 3 = 0 FROM numbers(100) SETTINGS engine_file_truncate_on_insert = 1;
SELECT rows, sum(b), sum(b != (sipHash64(n) % 3 = 0))
FROM
(
    SELECT 1 AS rows, * FROM file(currentDatabase() || '_parquet_bool_1.parquet', Parquet, 'n UInt64, b Bool')
    UNION ALL SELECT 63 AS rows, * FROM file(currentDatabase() || '_parquet_bool_63.parquet', Parquet, 'n UInt64, b Bool')
    UNION ALL SELECT 100 AS rows, * FROM file(currentDatabase() || '_parquet_bool_100.parquet', Parquet, 'n UInt64, b Bool')
)
GROUP BY rows ORDER BY rows;
