-- Tags: no-fasttest
-- Tag no-fasttest: needs Parquet and ORC

-- A NULL read into a non-Nullable column is replaced by the column's DEFAULT after the format,
-- so the format must not skip row groups by a filter on that column.

SET engine_file_truncate_on_insert = 1;
SET input_format_null_as_default = 1;
SET input_format_defaults_for_omitted_fields = 1;
SET input_format_parquet_filter_push_down = 1;
SET input_format_orc_filter_push_down = 1;
SET output_format_orc_row_index_stride = 10000;
SET max_insert_threads = 1;

SELECT '-- ORC';
INSERT INTO FUNCTION file(currentDatabase() || '_05998.orc', ORC)
SELECT if(number % 7 = 0, NULL, number + 1)::Nullable(Int64) AS id FROM numbers(20000);

SELECT countIf(id = -42) FROM file(currentDatabase() || '_05998.orc', ORC, 'id Int64 DEFAULT -42');
SELECT count() FROM file(currentDatabase() || '_05998.orc', ORC, 'id Int64 DEFAULT -42') WHERE id + 1 = -41;
SELECT count() FROM file(currentDatabase() || '_05998.orc', ORC, 'id Int64 DEFAULT -42') WHERE toInt32(id) = -42;
SELECT count() FROM file(currentDatabase() || '_05998.orc', ORC, 'id Int64 DEFAULT -42') WHERE id = -42;

SELECT '-- Parquet';
INSERT INTO FUNCTION file(currentDatabase() || '_05998.parquet', Parquet)
SELECT if(number % 2 = 0, NULL, toInt64(number)) AS k FROM numbers(10);

SELECT countIf(k = -1) FROM file(currentDatabase() || '_05998.parquet', Parquet, 'k Int64 DEFAULT -1');
SELECT count() FROM file(currentDatabase() || '_05998.parquet', Parquet, 'k Int64 DEFAULT -1') WHERE k = -1;
SELECT count() FROM file(currentDatabase() || '_05998.parquet', Parquet, 'k Int64 DEFAULT -1') WHERE k + 1 = 0;
SELECT count() FROM file(currentDatabase() || '_05998.parquet', Parquet, 'k Int64 DEFAULT -1') WHERE k IN (-1, 100);
SELECT count() FROM file(currentDatabase() || '_05998.parquet', Parquet, 'k Int64 DEFAULT -1') WHERE k < 0;

SELECT '-- subcolumn of a column with a DEFAULT';
INSERT INTO FUNCTION file(currentDatabase() || '_05998_tuple.orc', ORC)
SELECT if(number % 7 = 0, NULL, tuple(toInt64(number + 1)))::Nullable(Tuple(x Int64)) AS t FROM numbers(20000)
SETTINGS allow_experimental_nullable_tuple_type = 1;

SELECT count() FROM file(currentDatabase() || '_05998_tuple.orc', ORC, 't Tuple(x Int64) DEFAULT tuple(-1)')
WHERE t.x = -1 SETTINGS optimize_functions_to_subcolumns = 1;

SELECT '-- dotted column with a DEFAULT';
INSERT INTO FUNCTION file(currentDatabase() || '_05998_dotted.orc', ORC)
SELECT tuple(if(number % 7 = 0, NULL, number + 1))::Tuple(x Nullable(Int64)) AS t FROM numbers(20000);

SELECT count() FROM file(currentDatabase() || '_05998_dotted.orc', ORC, '`t.x` Int64 DEFAULT -42') WHERE `t.x` + 1 = -41;

SELECT '-- a conjunct on a column without a DEFAULT still prunes';
INSERT INTO FUNCTION file(currentDatabase() || '_05998_mixed.orc', ORC)
SELECT if(number % 7 = 0, NULL, number + 1)::Nullable(Int64) AS id, toInt64(number) AS k FROM numbers(20000);

-- `indexHint` counts the rows of the row groups the format keeps: only the first one has `k = 5`.
SELECT count() FROM file(currentDatabase() || '_05998_mixed.orc', ORC, 'id Int64 DEFAULT -42, k Int64') WHERE indexHint(k = 5) AND id = -42;
