-- Tags: no-fasttest
-- Tag no-fasttest: ORC is not built in fasttest.

-- A constant that the ORC column type can not hold must not prune row groups.
-- `count()` under `indexHint` is the number of rows read, 1000 per row group.

SET output_format_orc_row_index_stride = 1000;
SET input_format_orc_filter_push_down = 1;
SET engine_file_truncate_on_insert = 1;
SET max_insert_threads = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_05917.orc', ORC)
SELECT
    number::Int64 AS v,
    (number % 100)::Int8 AS i8,
    number::Int16 AS i16,
    number::Int32 AS i32,
    (number >= 5000)::Bool AS b
FROM numbers(10000);

SELECT 'v < 18446744073709551615', count() FROM file(currentDatabase() || '_05917.orc', ORC) WHERE v < 18446744073709551615;
SELECT 'v <= 9223372036854775808', count() FROM file(currentDatabase() || '_05917.orc', ORC) WHERE v <= 9223372036854775808;
SELECT 'v >= 9000 AND v <= 18446744073709551615', count() FROM file(currentDatabase() || '_05917.orc', ORC) WHERE v >= 9000 AND v <= 18446744073709551615;
SELECT 'NOT v > 18446744073709551615', count() FROM file(currentDatabase() || '_05917.orc', ORC) WHERE NOT (v > 18446744073709551615);
SELECT 'v > 18446744073709551615', count() FROM file(currentDatabase() || '_05917.orc', ORC) WHERE v > 18446744073709551615;
SELECT 'i8 < 18446744073709551615', count() FROM file(currentDatabase() || '_05917.orc', ORC) WHERE i8 < 18446744073709551615;
SELECT 'i16 < 18446744073709551615', count() FROM file(currentDatabase() || '_05917.orc', ORC) WHERE i16 < 18446744073709551615;
SELECT 'i32 < 18446744073709551615', count() FROM file(currentDatabase() || '_05917.orc', ORC) WHERE i32 < 18446744073709551615;

SELECT 'b != 2', count() FROM file(currentDatabase() || '_05917.orc', ORC) WHERE b != 2;
SELECT 'NOT b = 2', count() FROM file(currentDatabase() || '_05917.orc', ORC) WHERE NOT (b = 2);
SELECT 'b != -1', count() FROM file(currentDatabase() || '_05917.orc', ORC) WHERE b != -1;
SELECT 'b = 2', count() FROM file(currentDatabase() || '_05917.orc', ORC) WHERE b = 2;

-- Constants that fit still prune.
SELECT 'v < 1500 rows read', count() FROM file(currentDatabase() || '_05917.orc', ORC) WHERE indexHint(v < 1500);
SELECT 'v < 9223372036854775807', count() FROM file(currentDatabase() || '_05917.orc', ORC) WHERE v < 9223372036854775807;
SELECT 'b = 1 rows read', count() FROM file(currentDatabase() || '_05917.orc', ORC) WHERE indexHint(b = 1);
SELECT 'b != 0 rows read', count() FROM file(currentDatabase() || '_05917.orc', ORC) WHERE indexHint(b != 0);
