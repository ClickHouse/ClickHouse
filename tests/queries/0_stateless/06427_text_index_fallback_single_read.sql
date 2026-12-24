-- Tags: no-parallel-replicas
-- no-parallel-replicas: the check at the end reads the counters from the row of each query.

-- When a text index does not answer a predicate and the query returns the text column, the column is read only once.

SET use_skip_indexes = 1;
SET max_rows_to_read = 0; -- the limit disables `use_skip_indexes_on_data_read`
SET query_plan_direct_read_from_text_index = 1;
SET use_text_index_like_evaluation_by_dictionary_scan = 1;
-- Abandon the dictionary scan on the first token with a non-embedded posting list.
SET text_index_like_max_postings_to_read = 0;
SET use_text_index_pattern_bypass_cache = 0;
SET use_query_condition_cache = 0;
SET enable_multiple_prewhere_read_steps = 1;
SET optimize_move_to_prewhere = 1;
SET apply_string_filters_during_scan = 0;
SET query_plan_optimize_lazy_materialization = 0;
SET use_uncompressed_cache = 0;
SET use_columns_cache = 0;
SET max_threads = 1;
SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;

DROP TABLE IF EXISTS tab;

CREATE TABLE tab (id UInt64, k UInt8, s String, INDEX idx(s) TYPE text(tokenizer = splitByNonAlpha))
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;

INSERT INTO tab SELECT number, number % 2, concat('token', toString(number % 100), ' payload') FROM numbers(10000);

SELECT count(), sum(length(s)) FROM (SELECT s FROM tab WHERE s LIKE '%token4%' AND k = 1) SETTINGS use_skip_indexes_on_data_read = 0, log_comment = 'where 0';
SELECT count(), sum(length(s)) FROM (SELECT s FROM tab WHERE s LIKE '%token4%' AND k = 1) SETTINGS use_skip_indexes_on_data_read = 1, log_comment = 'where 1';
SELECT count(), sum(length(s)) FROM (SELECT s FROM tab WHERE s LIKE '%token4%' AND k = 1) SETTINGS query_plan_direct_read_from_text_index = 0, use_skip_indexes_on_data_read = 1, log_comment = 'where scan';

SELECT count(), sum(length(s)) FROM (SELECT s FROM tab PREWHERE s LIKE '%token4%') SETTINGS use_skip_indexes_on_data_read = 0, log_comment = 'prewhere 0';
SELECT count(), sum(length(s)) FROM (SELECT s FROM tab PREWHERE s LIKE '%token4%') SETTINGS use_skip_indexes_on_data_read = 1, log_comment = 'prewhere 1';
SELECT count(), sum(length(s)) FROM (SELECT s FROM tab PREWHERE s LIKE '%token4%') SETTINGS query_plan_direct_read_from_text_index = 0, use_skip_indexes_on_data_read = 1, log_comment = 'prewhere scan';

SELECT count(), sum(length(s)) FROM (SELECT s FROM tab WHERE s LIKE '%token4%') SETTINGS optimize_move_to_prewhere = 0, use_skip_indexes_on_data_read = 0, log_comment = 'filter 0';
SELECT count(), sum(length(s)) FROM (SELECT s FROM tab WHERE s LIKE '%token4%') SETTINGS optimize_move_to_prewhere = 0, use_skip_indexes_on_data_read = 1, log_comment = 'filter 1';
SELECT count(), sum(length(s)) FROM (SELECT s FROM tab WHERE s LIKE '%token4%') SETTINGS optimize_move_to_prewhere = 0, query_plan_direct_read_from_text_index = 0, use_skip_indexes_on_data_read = 1, log_comment = 'filter scan';

SYSTEM FLUSH LOGS query_log;

-- `s` takes at least 14 bytes per row: 10000 rows are read once, not twice.
SELECT
    log_comment,
    ProfileEvents['TextIndexDirectReadFallbackColumns'],
    ProfileEvents['RowsReadByPrewhereReaders'],
    ProfileEvents['RowsReadByMainReader'],
    ProfileEvents['SelectedBytes'] < 20000 * 14
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND match(log_comment, '^(where|prewhere|filter) (0|1|scan)$')
ORDER BY log_comment;

DROP TABLE tab;
