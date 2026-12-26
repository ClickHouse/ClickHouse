-- Tags: no-fasttest
-- Random settings limits: input_format_parquet_memory_high_watermark=(67108864, None); output_format_parquet_data_page_size=(1048576, None); output_format_parquet_row_group_size=(1000000, None); output_format_parquet_row_group_size_bytes=(536870912, None)
-- no-fasttest: the fast-test build does not have the Parquet format.
-- `apply_string_filters_during_scan` with regular expressions when reading Parquet: the substring that every match
-- contains is checked while decoding the values. Every query must return the same result with the setting disabled
-- and enabled. With the setting enabled, a recognized condition must check and replace values.

-- The string filters are not applied when the read columns may be written to the columns cache (randomized in tests).
-- With parallel replicas another replica may do the read, and its `ProfileEvents` never reach this query's `query_log` row.
SET use_columns_cache = 0, use_query_condition_cache = 0, enable_parallel_replicas = 0;

-- Without a dictionary the values are decoded one by one, and the filter is applied to them.
INSERT INTO FUNCTION file(currentDatabase() || '_06413.parquet', Parquet, 'id UInt64, s String')
SELECT number, concat(repeat('x', 256), if(number % 100 = 0, 'needle42', ''))
FROM numbers(100000)
SETTINGS engine_file_truncate_on_insert = 1, output_format_parquet_max_dictionary_size = 0;

SELECT 'applied';
SELECT 'match', count(), sum(length(s)) FROM file(currentDatabase() || '_06413.parquet', Parquet) PREWHERE match(s, 'needle([0-9]+)') SETTINGS apply_string_filters_during_scan = 0;
SELECT 'match', count(), sum(length(s)) FROM file(currentDatabase() || '_06413.parquet', Parquet) PREWHERE match(s, 'needle([0-9]+)') SETTINGS apply_string_filters_during_scan = 1, log_comment = '06413_regexp_applied_match';
SELECT 'extract equals', count(), sum(length(s)) FROM file(currentDatabase() || '_06413.parquet', Parquet) PREWHERE extract(s, 'needle([0-9]+)') = '42' SETTINGS apply_string_filters_during_scan = 0;
SELECT 'extract equals', count(), sum(length(s)) FROM file(currentDatabase() || '_06413.parquet', Parquet) PREWHERE extract(s, 'needle([0-9]+)') = '42' SETTINGS apply_string_filters_during_scan = 1, log_comment = '06413_regexp_applied_extract_equals';
SELECT 'length extractAll and LIKE', count(), sum(length(s)) FROM file(currentDatabase() || '_06413.parquet', Parquet) PREWHERE length(extractAll(s, 'needle([0-9]+)')) > 0 AND s LIKE '%needle%' SETTINGS apply_string_filters_during_scan = 0;
SELECT 'length extractAll and LIKE', count(), sum(length(s)) FROM file(currentDatabase() || '_06413.parquet', Parquet) PREWHERE length(extractAll(s, 'needle([0-9]+)')) > 0 AND s LIKE '%needle%' SETTINGS apply_string_filters_during_scan = 1, log_comment = '06413_regexp_applied_length_extract_all_and_like';

SELECT 'not applied';
SELECT 'extract equals empty', count(), sum(length(s)) FROM file(currentDatabase() || '_06413.parquet', Parquet) PREWHERE extract(s, 'needle([0-9]+)') = '' SETTINGS apply_string_filters_during_scan = 0;
SELECT 'extract equals empty', count(), sum(length(s)) FROM file(currentDatabase() || '_06413.parquet', Parquet) PREWHERE extract(s, 'needle([0-9]+)') = '' SETTINGS apply_string_filters_during_scan = 1, log_comment = '06413_regexp_not_applied_extract_equals_empty';
SELECT 'notEmpty extractAllGroupsHorizontal', count(), sum(length(s)) FROM file(currentDatabase() || '_06413.parquet', Parquet) PREWHERE notEmpty(extractAllGroupsHorizontal(s, 'needle([0-9]+)')) SETTINGS apply_string_filters_during_scan = 0;
SELECT 'notEmpty extractAllGroupsHorizontal', count(), sum(length(s)) FROM file(currentDatabase() || '_06413.parquet', Parquet) PREWHERE notEmpty(extractAllGroupsHorizontal(s, 'needle([0-9]+)')) SETTINGS apply_string_filters_during_scan = 1, log_comment = '06413_regexp_not_applied_not_empty_extract_all_groups_horizontal';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment,
    sum(ProfileEvents['StringValueFilterValuesChecked']) > 0,
    sum(ProfileEvents['StringValueFilterValuesReplaced']) > 0,
    sum(ProfileEvents['StringValueFilterBytesSkipped']) > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND startsWith(log_comment, '06413_regexp_')
GROUP BY log_comment ORDER BY log_comment;
