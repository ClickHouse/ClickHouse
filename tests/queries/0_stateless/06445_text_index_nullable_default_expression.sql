-- A text search predicate on a `Nullable` column in the parts where the text index does not answer it.
-- The virtual column is not `Nullable`, and it is computed there from the predicate, which is NULL for the NULL rows.

SET enable_full_text_index = 1;
SET use_skip_indexes = 1;
SET query_plan_direct_read_from_text_index = 1;
SET use_query_condition_cache = 0;
SET use_text_index_pattern_bypass_cache = 0;
SET use_text_index_like_evaluation_by_dictionary_scan = 1;
SET text_index_like_min_pattern_length = 1;
-- Abandon the scan of the dictionary at the first token that matches the pattern.
SET text_index_like_max_postings_to_read = 0;
-- A limit on rows disables the analysis of the index on data read.
SET max_rows_to_read = 0;

DROP TABLE IF EXISTS tab;

CREATE TABLE tab (id UInt64, n Nullable(String)) ENGINE = MergeTree ORDER BY id;

SYSTEM STOP MERGES tab;

-- Only the second part has the index. The postings of a token are not embedded into the dictionary, so they count for the limit above.
INSERT INTO tab SELECT number, [NULL, 'foo bar', 'baz'][number % 3 + 1] FROM numbers(30);
ALTER TABLE tab ADD INDEX idx n TYPE text(tokenizer = 'splitByNonAlpha');
INSERT INTO tab SELECT number, [NULL, 'foo bar', 'baz'][number % 3 + 1] FROM numbers(30, 30);

SELECT 'hasToken, a part has no index';
SELECT count(), sum(id) FROM tab WHERE hasToken(n, 'foo') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT count(), sum(id) FROM tab WHERE hasToken(n, 'foo') SETTINGS use_skip_indexes_on_data_read = 0;
SELECT count(), sum(id) FROM tab WHERE hasToken(n, 'foo') SETTINGS use_skip_indexes_on_data_read = 1;

-- `NOT hasToken` over the index returns the NULL rows, see https://github.com/ClickHouse/ClickHouse/issues/106922, so exclude them.
SELECT 'NOT hasToken, a part has no index';
SELECT count(), sum(id) FROM tab WHERE NOT hasToken(n, 'foo') AND n IS NOT NULL SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT count(), sum(id) FROM tab WHERE NOT hasToken(n, 'foo') AND n IS NOT NULL SETTINGS use_skip_indexes_on_data_read = 0;
SELECT count(), sum(id) FROM tab WHERE NOT hasToken(n, 'foo') AND n IS NOT NULL SETTINGS use_skip_indexes_on_data_read = 1;

SELECT 'LIKE, the scan of the dictionary is abandoned';
SELECT count(), sum(id) FROM tab WHERE id >= 30 AND n LIKE '%oo%' SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT count(), sum(id) FROM tab WHERE id >= 30 AND n LIKE '%oo%' SETTINGS use_skip_indexes_on_data_read = 0;
SELECT count(), sum(id) FROM tab WHERE id >= 30 AND n LIKE '%oo%' SETTINGS use_skip_indexes_on_data_read = 1;

SELECT 'NOT LIKE';
SELECT count(), sum(id) FROM tab WHERE id >= 30 AND NOT (n LIKE '%oo%') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT count(), sum(id) FROM tab WHERE id >= 30 AND NOT (n LIKE '%oo%') SETTINGS use_skip_indexes_on_data_read = 0;
SELECT count(), sum(id) FROM tab WHERE id >= 30 AND NOT (n LIKE '%oo%') SETTINGS use_skip_indexes_on_data_read = 1;

DROP TABLE tab;
