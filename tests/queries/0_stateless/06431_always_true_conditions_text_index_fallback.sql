-- The PREWHERE of a part is rewritten for two reasons at once: a condition is true for all rows of the part, so it is not
-- evaluated, and a text index is known not to answer a predicate in the part, so the predicate is computed from the text column.

SET enable_analyzer = 1;
SET enable_parallel_replicas = 0;
SET use_skip_indexes = 1;
SET max_rows_to_read = 0; -- the limit disables `use_skip_indexes_on_data_read`
SET query_plan_direct_read_from_text_index = 1;
SET use_text_index_like_evaluation_by_dictionary_scan = 1;
-- Abandon the dictionary scan on the first token with a non-embedded posting list.
SET text_index_like_max_postings_to_read = 0;
SET use_text_index_pattern_bypass_cache = 0;
SET use_query_condition_cache = 0, use_query_cache = 0;
SET optimize_move_to_prewhere = 1;
SET enable_multiple_prewhere_read_steps = 1;
SET use_statistics = 0;
-- They change the number of read bytes, which is checked at the end.
SET apply_string_filters_during_scan = 0, use_uncompressed_cache = 0, use_columns_cache = 0;
SET max_threads = 1;
SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;

DROP TABLE IF EXISTS atc_text;

-- The partition min-max index has the ranges of `d` and `s`.
CREATE TABLE atc_text (id UInt64, k UInt8, d Date, s String)
ENGINE = MergeTree PARTITION BY (toYYYYMM(d), empty(s)) ORDER BY id
SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0,
    add_minmax_index_for_numeric_columns = 0, add_minmax_index_for_string_columns = 0, auto_statistics_types = '';

SYSTEM STOP MERGES atc_text;

-- `d >= '2025-01-20'` is true for all rows of February and March, but not of January. February does not have the index.
INSERT INTO atc_text SELECT number, number % 2, toDate('2025-02-15') + number % 10, concat('token', toString(number % 100), ' payload') FROM numbers(10000);
ALTER TABLE atc_text ADD INDEX idx(s) TYPE text(tokenizer = splitByNonAlpha);
INSERT INTO atc_text SELECT number, number % 2, toDate('2025-01-15') + number % 10, concat('token', toString(number % 100), ' payload') FROM numbers(10000, 10000);
INSERT INTO atc_text SELECT number, number % 2, toDate('2025-03-15') + number % 10, concat('token', toString(number % 100), ' payload') FROM numbers(20000, 10000);

SELECT 'pattern';
SELECT count(), sum(id) FROM atc_text WHERE d >= '2025-01-20' AND s LIKE '%token4%' AND k = 1 SETTINGS optimize_skip_always_true_conditions = 0, use_skip_indexes_on_data_read = 0, log_comment = 'pattern 0 off';
SELECT count(), sum(id) FROM atc_text WHERE d >= '2025-01-20' AND s LIKE '%token4%' AND k = 1 SETTINGS optimize_skip_always_true_conditions = 1, use_skip_indexes_on_data_read = 0, log_comment = 'pattern 0 on';
SELECT count(), sum(id) FROM atc_text WHERE d >= '2025-01-20' AND s LIKE '%token4%' AND k = 1 SETTINGS optimize_skip_always_true_conditions = 0, use_skip_indexes_on_data_read = 1, log_comment = 'pattern 1 off';
SELECT count(), sum(id) FROM atc_text WHERE d >= '2025-01-20' AND s LIKE '%token4%' AND k = 1 SETTINGS optimize_skip_always_true_conditions = 1, use_skip_indexes_on_data_read = 1, log_comment = 'pattern 1 on';

-- Only the predicate is left in PREWHERE.
SELECT 'only the pattern is left';
SELECT count(), sum(id) FROM atc_text PREWHERE d >= '2025-01-20' AND s LIKE '%token4%' SETTINGS optimize_skip_always_true_conditions = 0, use_skip_indexes_on_data_read = 0, log_comment = 'left 0 off';
SELECT count(), sum(id) FROM atc_text PREWHERE d >= '2025-01-20' AND s LIKE '%token4%' SETTINGS optimize_skip_always_true_conditions = 1, use_skip_indexes_on_data_read = 0, log_comment = 'left 0 on';
SELECT count(), sum(id) FROM atc_text PREWHERE d >= '2025-01-20' AND s LIKE '%token4%' SETTINGS optimize_skip_always_true_conditions = 0, use_skip_indexes_on_data_read = 1, log_comment = 'left 1 off';
SELECT count(), sum(id) FROM atc_text PREWHERE d >= '2025-01-20' AND s LIKE '%token4%' SETTINGS optimize_skip_always_true_conditions = 1, use_skip_indexes_on_data_read = 1, log_comment = 'left 1 on';

-- The index answers the predicate in January and March.
SELECT 'token';
SELECT count(), sum(id) FROM atc_text PREWHERE d >= '2025-01-20' AND hasToken(s, 'token7') SETTINGS optimize_skip_always_true_conditions = 0, use_skip_indexes_on_data_read = 0, log_comment = 'token 0 off';
SELECT count(), sum(id) FROM atc_text PREWHERE d >= '2025-01-20' AND hasToken(s, 'token7') SETTINGS optimize_skip_always_true_conditions = 1, use_skip_indexes_on_data_read = 0, log_comment = 'token 0 on';
SELECT count(), sum(id) FROM atc_text PREWHERE d >= '2025-01-20' AND hasToken(s, 'token7') SETTINGS optimize_skip_always_true_conditions = 0, use_skip_indexes_on_data_read = 1, log_comment = 'token 1 off';
SELECT count(), sum(id) FROM atc_text PREWHERE d >= '2025-01-20' AND hasToken(s, 'token7') SETTINGS optimize_skip_always_true_conditions = 1, use_skip_indexes_on_data_read = 1, log_comment = 'token 1 on';

-- The removed condition reads the same column as the predicate.
SELECT 'same column';
SELECT count(), sum(length(s)) FROM atc_text PREWHERE s >= 'token' AND s LIKE '%token4%' SETTINGS optimize_skip_always_true_conditions = 0, use_skip_indexes_on_data_read = 0, log_comment = 'same 0 off';
SELECT count(), sum(length(s)) FROM atc_text PREWHERE s >= 'token' AND s LIKE '%token4%' SETTINGS optimize_skip_always_true_conditions = 1, use_skip_indexes_on_data_read = 0, log_comment = 'same 0 on';
SELECT count(), sum(length(s)) FROM atc_text PREWHERE s >= 'token' AND s LIKE '%token4%' SETTINGS optimize_skip_always_true_conditions = 0, use_skip_indexes_on_data_read = 1, log_comment = 'same 1 off';
SELECT count(), sum(length(s)) FROM atc_text PREWHERE s >= 'token' AND s LIKE '%token4%' SETTINGS optimize_skip_always_true_conditions = 1, use_skip_indexes_on_data_read = 1, log_comment = 'same 1 on';

-- Nothing is left in PREWHERE in February and March, and the predicate is computed after it.
SELECT 'pattern after PREWHERE';
SELECT count(), sum(id) FROM atc_text PREWHERE d >= '2025-01-20' WHERE s LIKE '%token4%' SETTINGS optimize_move_to_prewhere = 0, optimize_skip_always_true_conditions = 0, use_skip_indexes_on_data_read = 0, log_comment = 'after 0 off';
SELECT count(), sum(id) FROM atc_text PREWHERE d >= '2025-01-20' WHERE s LIKE '%token4%' SETTINGS optimize_move_to_prewhere = 0, optimize_skip_always_true_conditions = 1, use_skip_indexes_on_data_read = 0, log_comment = 'after 0 on';
SELECT count(), sum(id) FROM atc_text PREWHERE d >= '2025-01-20' WHERE s LIKE '%token4%' SETTINGS optimize_move_to_prewhere = 0, optimize_skip_always_true_conditions = 0, use_skip_indexes_on_data_read = 1, log_comment = 'after 1 off';
SELECT count(), sum(id) FROM atc_text PREWHERE d >= '2025-01-20' WHERE s LIKE '%token4%' SETTINGS optimize_move_to_prewhere = 0, optimize_skip_always_true_conditions = 1, use_skip_indexes_on_data_read = 1, log_comment = 'after 1 on';

-- The column of PREWHERE and the columns of both conditions are returned.
SELECT 'returned columns';
SELECT d >= '2025-01-20' AND s LIKE '%token4%' AS c, toTypeName(c), count(), max(d), sum(length(s)) FROM atc_text PREWHERE c GROUP BY c SETTINGS optimize_skip_always_true_conditions = 0, use_skip_indexes_on_data_read = 0, log_comment = 'returned 0 off';
SELECT d >= '2025-01-20' AND s LIKE '%token4%' AS c, toTypeName(c), count(), max(d), sum(length(s)) FROM atc_text PREWHERE c GROUP BY c SETTINGS optimize_skip_always_true_conditions = 1, use_skip_indexes_on_data_read = 0, log_comment = 'returned 0 on';
SELECT d >= '2025-01-20' AND s LIKE '%token4%' AS c, toTypeName(c), count(), max(d), sum(length(s)) FROM atc_text PREWHERE c GROUP BY c SETTINGS optimize_skip_always_true_conditions = 0, use_skip_indexes_on_data_read = 1, log_comment = 'returned 1 off';
SELECT d >= '2025-01-20' AND s LIKE '%token4%' AS c, toTypeName(c), count(), max(d), sum(length(s)) FROM atc_text PREWHERE c GROUP BY c SETTINGS optimize_skip_always_true_conditions = 1, use_skip_indexes_on_data_read = 1, log_comment = 'returned 1 on';

SYSTEM FLUSH LOGS query_log;

-- Per query: the predicates known before reading to be computed from the text column and the conditions removed, both counted per part.
-- When the index is analyzed during the read, only the part without the index is known. In the other parts the index reader computes the pattern.
SELECT 'events';
SELECT
    log_comment,
    ProfileEvents['TextIndexDirectReadFallbackColumns'],
    ProfileEvents['PrewhereConditionsSkippedAsAlwaysTrue']
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND match(log_comment, '^(pattern|left|token|same|after|returned) (0|1) (off|on)$')
ORDER BY log_comment;

-- `d` of 2 bytes per row is not read in February and March, where the only condition on it is removed.
SELECT 'bytes of the removed column';
SELECT
    extract(log_comment, '^\\w+ \\d') AS query,
    sumIf(read_bytes, log_comment LIKE '% off') - sumIf(read_bytes, log_comment LIKE '% on') AS saved_bytes
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND match(log_comment, '^(left|after) (0|1) (off|on)$')
GROUP BY query
ORDER BY query;

DROP TABLE atc_text;
