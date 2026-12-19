-- The stored minimum is 'ab' padded with two zero bytes. Reading it as `String` strips both bytes.
SET engine_file_truncate_on_insert = 1;
SET output_format_parquet_fixed_string_as_fixed_byte_array = 1;
SET output_format_parquet_write_page_index = 1;
SET input_format_parquet_use_offset_index = 1;
SET use_query_condition_cache = 0;
SET use_columns_cache = 0;

INSERT INTO FUNCTION file(currentDatabase() || '_06300.parquet', Parquet, 'k FixedString(4)') VALUES ('ab'), ('zz');

-- Check row-group statistics and the page index independently.
SELECT count() FROM file(currentDatabase() || '_06300.parquet', Parquet, 'k String') WHERE k = 'ab'
SETTINGS input_format_parquet_filter_push_down = 1, input_format_parquet_page_filter_push_down = 0;

SELECT count() FROM file(currentDatabase() || '_06300.parquet', Parquet, 'k String') WHERE k = 'ab'
SETTINGS input_format_parquet_filter_push_down = 0, input_format_parquet_page_filter_push_down = 1;

SELECT count() FROM file(currentDatabase() || '_06300.parquet', Parquet, 'k LowCardinality(Nullable(String))') WHERE k = 'ab'
SETTINGS input_format_parquet_filter_push_down = 1, input_format_parquet_page_filter_push_down = 1;

-- Only the converted maximum can rule out this range. Without pruning, `indexHint` lets both rows through.
SELECT count() FROM file(currentDatabase() || '_06300.parquet', Parquet, 'k String') WHERE indexHint(k > 'zz')
SETTINGS input_format_parquet_filter_push_down = 1, input_format_parquet_page_filter_push_down = 0;

-- The original `FixedString` maximum must keep its padding.
SELECT hex(k) FROM file(currentDatabase() || '_06300.parquet', Parquet, 'k FixedString(4)') WHERE k = toFixedString('zz', 4)
SETTINGS input_format_parquet_filter_push_down = 1, input_format_parquet_page_filter_push_down = 1;
