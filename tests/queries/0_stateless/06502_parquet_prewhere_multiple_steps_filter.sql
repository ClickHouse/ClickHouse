-- Tags: no-fasttest
-- no-fasttest: Parquet support is not built in fast-test images

-- Every PREWHERE step narrows the filter of the previous one.
-- 1003 rows in a block: 15 groups of 64 rows and a tail.
SET input_format_parquet_max_block_size = 1003, enable_multiple_prewhere_read_steps = 1, allow_reorder_prewhere_conditions = 0;

INSERT INTO FUNCTION file(currentDatabase() || '_steps.parquet', Parquet)
SELECT number AS k, cityHash64(number, 1) % 100 AS a, cityHash64(number, 2) % 100 AS b, cityHash64(number, 3) % 100 AS c
FROM numbers(20000)
SETTINGS engine_file_truncate_on_insert = 1;

SELECT count(), sum(cityHash64(k)) = (SELECT sum(cityHash64(number)) FROM numbers(20000)
    WHERE cityHash64(number, 1) % 100 < 70 AND cityHash64(number, 2) % 100 < 50 AND cityHash64(number, 3) % 100 >= 40)
FROM file(currentDatabase() || '_steps.parquet') PREWHERE a < 70 AND b < 50 AND c >= 40;
