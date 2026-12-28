-- PLAIN-encoded Parquet string pages decoded while the scan-time string filter is active and an earlier
-- PREWHERE step has already left a row filter, and a page whose encoded length runs past the page end.
-- Expected behaviour: with `apply_string_filters_during_scan` the reader may return an empty string instead
-- of a value that does not match a substring condition of PREWHERE. The contract in
-- src/Common/StringValueFilter.h is that this "cannot change the query result", because that condition is a
-- conjunct of the PREWHERE expression and so rejects the row; PREWHERE itself only reads less data
-- (docs/reference/statements/select/prewhere.mdx). Malformed input is rejected with INCORRECT_DATA.

SET engine_file_truncate_on_insert = 1;

-- One PLAIN row group in a single data page, no page index: every subgroup after the first continues the
-- open page, which is what lets the reader pass the row filter of the earlier step into the decoder.
INSERT INTO FUNCTION file(currentDatabase() || '_06514.parquet', Parquet, 'id UInt32, s String')
SELECT number, if(number % 5 = 0, 'lorem needle ipsum padding ' || toString(number),
    'nothing interesting here at all ' || toString(number))
FROM numbers(5000)
SETTINGS output_format_parquet_max_dictionary_size = 0, output_format_parquet_row_group_size = 1000000,
    output_format_parquet_row_group_size_bytes = 1000000000, output_format_parquet_data_page_size = 100000000,
    output_format_parquet_batch_size = 65536, output_format_parquet_write_page_index = 0,
    output_format_parquet_write_bloom_filter = 0, output_format_parquet_compression_method = 'none',
    output_format_parquet_parallel_encoding = 0, output_format_parquet_use_data_page_v2 = 0;

-- `id % 3 = 0` is the first step and leaves a row filter, `s` is read by the second step and gets the string
-- filter. Every 15th row matches both conjuncts, and a row whose `s` was decoded as an empty string is rejected
-- by the second step, so both reads must print the same count, the same sum and the same smallest and largest value.
SELECT count(), sum(id), min(s), max(s) FROM file(currentDatabase() || '_06514.parquet', Parquet)
PREWHERE id % 3 = 0 AND s LIKE '%needle%'
SETTINGS apply_string_filters_during_scan = 1, parquet_adaptive_prewhere_step_order = 0,
    enable_multiple_prewhere_read_steps = 1, input_format_parquet_max_block_size = 1000,
    input_format_parquet_use_offset_index = 0, input_format_parquet_skip_prewhere_for_matching_row_groups = 0,
    input_format_parquet_preserve_order = 0, use_columns_cache = 0, max_threads = 1;

SELECT count(), sum(id), min(s), max(s) FROM file(currentDatabase() || '_06514.parquet', Parquet)
PREWHERE id % 3 = 0 AND s LIKE '%needle%'
SETTINGS apply_string_filters_during_scan = 0, parquet_adaptive_prewhere_step_order = 0,
    enable_multiple_prewhere_read_steps = 1, input_format_parquet_max_block_size = 1000,
    input_format_parquet_use_offset_index = 0, input_format_parquet_skip_prewhere_for_matching_row_groups = 0,
    input_format_parquet_preserve_order = 0, use_columns_cache = 0, max_threads = 1;

-- A page of two PLAIN values, 'AAAAAAAAAA' and an empty string, written without compression and without a
-- checksum, so that the page holds the encoded values verbatim and a patched length is not caught by the CRC.
INSERT INTO FUNCTION file(currentDatabase() || '_06514_plain.parquet', Parquet, 's String')
SELECT ['AAAAAAAAAA', ''][number + 1] FROM numbers(2)
SETTINGS output_format_parquet_max_dictionary_size = 0, output_format_parquet_compression_method = 'none',
    output_format_parquet_write_checksums = 0, output_format_parquet_write_page_index = 0,
    output_format_parquet_write_bloom_filter = 0, output_format_parquet_parallel_encoding = 0,
    output_format_parquet_use_data_page_v2 = 0;

-- The 4-byte length prefix of the first value is raised from 10 to 12. The first value still fits in the page,
-- but the stream then ends 2 bytes before the length prefix of the second value.
INSERT INTO FUNCTION file(currentDatabase() || '_06514_truncated.parquet', RawBLOB)
SELECT replaceOne(raw_blob, unhex('0A000000') || 'AAAAAAAAAA', unhex('0C000000') || 'AAAAAAAAAA')
FROM file(currentDatabase() || '_06514_plain.parquet', RawBLOB);

SELECT s FROM file(currentDatabase() || '_06514_plain.parquet', Parquet) ORDER BY s;
SELECT s FROM file(currentDatabase() || '_06514_truncated.parquet', Parquet); -- { serverError INCORRECT_DATA }
