-- Tags: no-parallel-replicas
-- no-parallel-replicas: the check at the end reads the counters from the row of each query.

-- When it is known before reading that a text index does not answer a predicate in a part, the predicate is computed from the
-- text column in PREWHERE. It runs after the conditions on smaller columns, so it reads the text only for the rows that passed them.

SET use_skip_indexes = 1;
SET use_skip_indexes_on_data_read = 0;
SET max_rows_to_read = 0; -- the limit disables `use_skip_indexes_on_data_read`
SET query_plan_direct_read_from_text_index = 1;
SET query_plan_text_index_add_hint = 1;
SET use_text_index_like_evaluation_by_dictionary_scan = 1;
-- Abandon the dictionary scan on the first token with a non-embedded posting list.
SET text_index_like_max_postings_to_read = 0;
SET use_text_index_pattern_bypass_cache = 0;
-- Never use the index for phrases.
SET text_index_hint_max_selectivity = 0;
SET use_query_condition_cache = 0;
SET optimize_move_to_prewhere = 1;
SET allow_reorder_prewhere_conditions = 1;
SET enable_multiple_prewhere_read_steps = 1;
SET use_statistics = 0;
SET max_threads = 1;
-- The next step of PREWHERE skips whole granules, but not a granule which is cut by the end of a block.
SET max_block_size = 65536;
SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;

DROP TABLE IF EXISTS tab;
DROP TABLE IF EXISTS tab_partial;
DROP TABLE IF EXISTS tab_expressions;
DROP TABLE IF EXISTS tab_compact;

-- `k = 1` and the word `first` only in the first granule.
CREATE TABLE tab
(
    id UInt64,
    k UInt8,
    s String,
    body String,
    INDEX idx(s) TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1, posting_list_codec = 'pfor')
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0, allow_experimental_text_index_phrase_search = 1;

INSERT INTO tab SELECT number, if(number < 100, 1, 2), concat('token', toString(number % 100), if(number < 100, ' first', ' other'), ' payload word'), randomPrintableASCII(300) FROM numbers(10000);

-- The index is built only in the second part, which has one granule.
CREATE TABLE tab_partial (id UInt64, k UInt8, s String)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;

SYSTEM STOP MERGES tab_partial;
INSERT INTO tab_partial SELECT id, k, s FROM tab;
ALTER TABLE tab_partial ADD INDEX idx(s) TYPE text(tokenizer = splitByNonAlpha);
INSERT INTO tab_partial SELECT id, k, s FROM tab ORDER BY id LIMIT 100;

-- The index of `t` does not know the order of the words, so it is only a hint for `t = 'x y'`.
CREATE TABLE tab_expressions
(
    id UInt64,
    k UInt8,
    s String,
    n Nullable(String),
    t String,
    INDEX idx_s(s) TYPE text(tokenizer = splitByNonAlpha),
    INDEX idx_n(n) TYPE text(tokenizer = splitByNonAlpha),
    INDEX idx_t(t) TYPE text(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;

INSERT INTO tab_expressions SELECT id, k, s, if(id % 7 = 0, NULL, s), if(id % 3 = 0, 'x y', 'y x') FROM tab;

CREATE TABLE tab_compact (id UInt64, k UInt8, s String)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = '1G', add_minmax_index_for_numeric_columns = 0;

SYSTEM STOP MERGES tab_compact;
INSERT INTO tab_compact SELECT id, k, s FROM tab;
ALTER TABLE tab_compact ADD INDEX idx(s) TYPE text(tokenizer = splitByNonAlpha);
INSERT INTO tab_compact SELECT id, k, s FROM tab ORDER BY id LIMIT 100;

-- With `use_skip_indexes_on_data_read = 1` the rows of the index reader are counted as well, with the direct read or without it.
SELECT 'part without the index';
SELECT count() FROM tab_partial WHERE hasToken(s, 'payload') AND k = 1 SETTINGS log_comment = 'absent';
SELECT count() FROM tab_partial WHERE hasToken(s, 'payload') AND k = 1 SETTINGS query_plan_direct_read_from_text_index = 0, log_comment = 'absent scan';
SELECT count() FROM tab_partial WHERE hasToken(s, 'payload') AND k = 1 SETTINGS use_skip_indexes_on_data_read = 1, log_comment = 'absent on data read';
SELECT count() FROM tab_partial WHERE hasToken(s, 'payload') AND k = 1 SETTINGS use_skip_indexes_on_data_read = 1, query_plan_direct_read_from_text_index = 0, log_comment = 'absent on data read scan';

SELECT 'pattern';
SELECT count() FROM tab WHERE s LIKE '%token4%' AND k = 1 SETTINGS log_comment = 'like';
SELECT count() FROM tab WHERE s LIKE '%token4%' AND k = 1 SETTINGS query_plan_direct_read_from_text_index = 0, log_comment = 'like scan';

SELECT 'phrase';
SELECT count() FROM tab WHERE hasPhrase(s, 'payload word') AND k = 1 SETTINGS log_comment = 'phrase';
SELECT count() FROM tab WHERE hasPhrase(s, 'payload word') AND k = 1 SETTINGS query_plan_direct_read_from_text_index = 0, log_comment = 'phrase scan';

SELECT 'pattern before a wider column';
SELECT count() FROM tab WHERE body LIKE '%a%' AND s LIKE '%first%' SETTINGS log_comment = 'wide' FORMAT Null;
SELECT count() FROM tab WHERE body LIKE '%a%' AND s LIKE '%first%' SETTINGS query_plan_direct_read_from_text_index = 0, log_comment = 'wide scan' FORMAT Null;

SELECT 'pattern on a Nullable column';
SELECT count() FROM tab_expressions WHERE n LIKE '%token4%' AND k = 1 SETTINGS log_comment = 'nullable';
SELECT count() FROM tab_expressions WHERE n LIKE '%token4%' AND k = 1 SETTINGS query_plan_direct_read_from_text_index = 0, log_comment = 'nullable scan';

-- The index answers the predicates on `n`, so they run before the pattern. Most granules have both words, but no row has both.
SELECT 'pattern and predicates on a Nullable column';
SELECT count() FROM tab_expressions WHERE s LIKE '%token4%' AND hasToken(n, 'token1') AND hasToken(n, 'token2') SETTINGS log_comment = 'nullable from index';

-- The rows of the hint are counted as well.
SELECT 'pattern and a hint';
SELECT count() FROM tab_expressions WHERE s LIKE '%token4%' AND t = 'x y' AND k = 1 SETTINGS log_comment = 'hint';
SELECT count() FROM tab_expressions WHERE s LIKE '%token4%' AND t = 'x y' AND k = 1 SETTINGS query_plan_direct_read_from_text_index = 0, log_comment = 'hint scan';

-- The sizes of the columns are not known in compact parts, so the conditions on them keep the order of the query.
SELECT 'compact parts';
SELECT count() FROM tab_compact WHERE k = 1 AND hasToken(s, 'payload') SETTINGS log_comment = 'compact';
SELECT count() FROM tab_compact WHERE k = 1 AND hasToken(s, 'payload') SETTINGS query_plan_direct_read_from_text_index = 0, log_comment = 'compact scan';

SELECT 'PREWHERE of the user keeps its order';
SELECT count() FROM tab PREWHERE s LIKE '%token4%' AND k = 1 SETTINGS log_comment = 'user';
SELECT count() FROM tab PREWHERE s LIKE '%token4%' AND k = 1 SETTINGS query_plan_direct_read_from_text_index = 0, log_comment = 'user scan';
SELECT count() FROM tab WHERE s LIKE '%token4%' AND k = 1 SETTINGS allow_reorder_prewhere_conditions = 0, log_comment = 'no reorder';
SELECT count() FROM tab WHERE s LIKE '%token4%' AND k = 1 SETTINGS allow_reorder_prewhere_conditions = 0, query_plan_direct_read_from_text_index = 0, log_comment = 'no reorder scan';

SYSTEM FLUSH LOGS query_log;

SELECT
    log_comment,
    ProfileEvents['TextIndexDirectReadFallbackColumns'],
    ProfileEvents['TextIndexPhraseFallbacks'],
    ProfileEvents['RowsReadByPrewhereReaders'],
    ProfileEvents['RowsReadByMainReader']
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND match(log_comment, '^(absent|absent on data read|like|phrase|wide|nullable|nullable from index|hint|compact|user|no reorder)( scan)?$')
ORDER BY log_comment;

DROP TABLE tab;
DROP TABLE tab_partial;
DROP TABLE tab_expressions;
DROP TABLE tab_compact;
