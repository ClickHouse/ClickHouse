-- A text search predicate on a `Nullable` column in the parts where the text index does not answer it.
-- The virtual column is not `Nullable`, and it is computed there from the predicate, which is NULL for the NULL rows.

SET enable_full_text_index = 1;
SET use_skip_indexes = 1;
SET query_plan_direct_read_from_text_index = 1;
SET use_query_condition_cache = 0;
SET use_text_index_pattern_bypass_cache = 0;
SET use_text_index_like_evaluation_by_dictionary_scan = 1;
SET text_index_like_min_pattern_length = 1;
-- Abandon the scan of the dictionary at once.
SET text_index_like_max_postings_to_read = 0;
-- A limit on rows disables the analysis of the index on data read.
SET max_rows_to_read = 0;

DROP TABLE IF EXISTS tab;

CREATE TABLE tab (id UInt64, n Nullable(String)) ENGINE = MergeTree ORDER BY id;

SYSTEM STOP MERGES tab;

-- The first part has no index.
INSERT INTO tab VALUES (1, 'foo bar'), (2, NULL), (3, 'baz');
ALTER TABLE tab ADD INDEX idx n TYPE text(tokenizer = 'splitByNonAlpha');
INSERT INTO tab VALUES (4, 'foo bar'), (5, NULL), (6, 'baz');

SELECT 'hasToken';
SELECT id FROM tab WHERE hasToken(n, 'foo') ORDER BY id SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT id FROM tab WHERE hasToken(n, 'foo') ORDER BY id SETTINGS use_skip_indexes_on_data_read = 0;
SELECT id FROM tab WHERE hasToken(n, 'foo') ORDER BY id SETTINGS use_skip_indexes_on_data_read = 1;

-- `NOT hasToken` over the index returns the NULL rows, see https://github.com/ClickHouse/ClickHouse/issues/106922, so exclude them.
SELECT 'NOT hasToken';
SELECT id FROM tab WHERE NOT hasToken(n, 'foo') AND n IS NOT NULL ORDER BY id SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT id FROM tab WHERE NOT hasToken(n, 'foo') AND n IS NOT NULL ORDER BY id SETTINGS use_skip_indexes_on_data_read = 0;
SELECT id FROM tab WHERE NOT hasToken(n, 'foo') AND n IS NOT NULL ORDER BY id SETTINGS use_skip_indexes_on_data_read = 1;

SELECT 'LIKE';
SELECT id FROM tab WHERE n LIKE '%oo%' ORDER BY id SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT id FROM tab WHERE n LIKE '%oo%' ORDER BY id SETTINGS use_skip_indexes_on_data_read = 0;
SELECT id FROM tab WHERE n LIKE '%oo%' ORDER BY id SETTINGS use_skip_indexes_on_data_read = 1;

SELECT 'NOT LIKE';
SELECT id FROM tab WHERE NOT (n LIKE '%oo%') ORDER BY id SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT id FROM tab WHERE NOT (n LIKE '%oo%') ORDER BY id SETTINGS use_skip_indexes_on_data_read = 0;
SELECT id FROM tab WHERE NOT (n LIKE '%oo%') ORDER BY id SETTINGS use_skip_indexes_on_data_read = 1;

DROP TABLE tab;
