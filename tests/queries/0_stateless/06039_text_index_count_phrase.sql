-- Tags: no-parallel-replicas
-- no-parallel-replicas: parallel replicas do not use the count step, and the test checks the plan.

-- `SELECT count() ... WHERE hasPhrase(...)` is answered from the positions of the text index.
-- Every count must equal the count with the optimization off and the count on a table without an index.

SET use_skip_indexes = 1;
SET query_plan_direct_read_from_text_index = 1;
SET optimize_trivial_count_query = 1;
SET query_plan_optimize_count_from_text_index = 1;
SET max_rows_to_group_by = 0; -- make_distributed_plan rejects a nonzero limit
SET make_distributed_plan = 0;
SET serialize_query_plan = 0;
SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS tab;
DROP TABLE IF EXISTS tab_ref;
DROP TABLE IF EXISTS tab_none;
DROP TABLE IF EXISTS tab_large;
DROP TABLE IF EXISTS tab_large_none;
DROP TABLE IF EXISTS tab_null;
DROP TABLE IF EXISTS tab_partial;
DROP TABLE IF EXISTS tab_patch;

CREATE TABLE tab_ref (id UInt32, text String, tag String) ENGINE = MergeTree ORDER BY id;

CREATE TABLE tab
(
    id UInt32,
    text String,
    tag String,
    INDEX idx text TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1),
    INDEX idx_tag tag TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1)
)
ENGINE = MergeTree
ORDER BY id
-- CI may inject a tiny `text_index_max_processed_tokens_before_flush` or `text_index_max_memory_usage_before_flush`: the
-- lightweight delete below then rebuilds the text indexes from hundreds of temporary segments, which takes minutes with a
-- sanitizer and object storage.
SETTINGS allow_experimental_text_index_phrase_search = 1, index_granularity = 1000, text_index_max_processed_tokens_before_flush = 100000000,
    text_index_max_memory_usage_before_flush = 1073741824;

-- 160000 rows span three 65536-row chunks of phrase results, which 1000-row granules do not align with.
-- Rows 65535 and 131071 end a chunk with 'alpha beta', rows 65536 and 131072 start one with 'go go go'.
INSERT INTO tab_ref SELECT number, multiIf(
    number % 8 = 0, 'go go go',
    number % 8 = 1, 'beta alpha',
    number % 8 = 2, 'go go',
    number % 8 = 3, 'go x go',
    number % 8 = 4, 'alpha beta gamma',
    number % 8 = 5, 'delta',
    number % 8 = 6, 'delta epsilon',
    'alpha beta'), if(number % 5 = 0, 'alpha beta', 'beta alpha')
FROM numbers(160000);
-- Postings embedded in the dictionary (3 rows) and raw (7 and 10 rows).
INSERT INTO tab_ref SELECT 160000 + number, if(number < 3, 'rare word', 'common word'), 'none' FROM numbers(10);

INSERT INTO tab SELECT * FROM tab_ref WHERE id < 160000;
INSERT INTO tab SELECT * FROM tab_ref WHERE id >= 160000;

SELECT '-- the count step is used';
SELECT count() FROM (EXPLAIN SELECT count() FROM tab WHERE hasPhrase(text, 'alpha beta'))
WHERE explain LIKE '%ReadFromTextIndexCount (Trivial count from text index (idx, phrase = ["alpha", "beta"]))%';
SELECT count() FROM (EXPLAIN SELECT count() FROM tab WHERE hasPhrase(text, 'go go'))
WHERE explain LIKE '%ReadFromTextIndexCount (Trivial count from text index (idx, phrase = ["go", "go"]))%';
SELECT count() FROM (EXPLAIN SELECT count() FROM tab WHERE hasPhrase(text, 'alpha'))
WHERE explain LIKE '%ReadFromTextIndexCount (Trivial count from text index (idx, phrase = ["alpha"]))%';
SELECT count() FROM (EXPLAIN SELECT count() FROM tab WHERE hasPhrase(tag, 'alpha beta'))
WHERE explain LIKE '%ReadFromTextIndexCount (Trivial count from text index (idx_tag, phrase = ["alpha", "beta"]))%';
SELECT count() FROM (EXPLAIN SELECT count() FROM tab WHERE hasPhrase(text, 'alpha beta') SETTINGS query_plan_optimize_count_from_text_index = 0)
WHERE explain LIKE '%ReadFromTextIndexCount%';

SELECT '-- two tokens, matches at the chunk borders';
SELECT count() FROM tab WHERE hasPhrase(text, 'alpha beta');
SELECT count() FROM tab WHERE hasPhrase(text, 'alpha beta') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab_ref WHERE hasPhrase(text, 'alpha beta');
-- With four streams the 160000-row part is cut into three slices at the chunk borders.
SELECT count() FROM tab WHERE hasPhrase(text, 'alpha beta') SETTINGS max_threads = 4;

SELECT '-- reversed order';
SELECT count() FROM tab WHERE hasPhrase(text, 'beta alpha');
SELECT count() FROM tab WHERE hasPhrase(text, 'beta alpha') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab_ref WHERE hasPhrase(text, 'beta alpha');

SELECT '-- three tokens';
SELECT count() FROM tab WHERE hasPhrase(text, 'alpha beta gamma');
SELECT count() FROM tab WHERE hasPhrase(text, 'alpha beta gamma') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab_ref WHERE hasPhrase(text, 'alpha beta gamma');

SELECT '-- all tokens in a row, never adjacent';
SELECT count() FROM tab WHERE hasPhrase(text, 'gamma beta');
SELECT count() FROM tab WHERE hasPhrase(text, 'gamma beta') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab_ref WHERE hasPhrase(text, 'gamma beta');

SELECT '-- a repeated token';
SELECT count() FROM tab WHERE hasPhrase(text, 'go go');
SELECT count() FROM tab WHERE hasPhrase(text, 'go go') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab_ref WHERE hasPhrase(text, 'go go');
SELECT count() FROM tab WHERE hasPhrase(text, 'go go') SETTINGS max_threads = 4;
SELECT count() FROM tab WHERE hasPhrase(text, 'go go go');
SELECT count() FROM tab WHERE hasPhrase(text, 'go go go') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab_ref WHERE hasPhrase(text, 'go go go');

SELECT '-- a single token';
SELECT count() FROM tab WHERE hasPhrase(text, 'alpha');
SELECT count() FROM tab WHERE hasPhrase(text, 'alpha') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab_ref WHERE hasPhrase(text, 'alpha');

SELECT '-- embedded and raw postings';
SELECT count() FROM tab WHERE hasPhrase(text, 'rare word');
SELECT count() FROM tab WHERE hasPhrase(text, 'rare word') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab_ref WHERE hasPhrase(text, 'rare word');
SELECT count() FROM tab WHERE hasPhrase(text, 'common word');
SELECT count() FROM tab WHERE hasPhrase(text, 'common word') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab_ref WHERE hasPhrase(text, 'common word');

SELECT '-- a missing token';
SELECT count() FROM tab WHERE hasPhrase(text, 'missing phrase');
SELECT count() FROM tab WHERE hasPhrase(text, 'missing phrase') SETTINGS query_plan_optimize_count_from_text_index = 0;

SELECT '-- the second index';
SELECT count() FROM tab WHERE hasPhrase(tag, 'alpha beta');
SELECT count() FROM tab WHERE hasPhrase(tag, 'alpha beta') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab_ref WHERE hasPhrase(tag, 'alpha beta');

SELECT '-- an array phrase';
SELECT count() FROM tab WHERE hasPhrase(text, ['alpha', 'beta']);
SELECT count() FROM tab WHERE hasPhrase(text, ['alpha', 'beta']) SETTINGS query_plan_optimize_count_from_text_index = 0;

SELECT '-- the reader evaluates the phrase on the column instead';
SELECT count() FROM tab WHERE hasPhrase(text, 'alpha beta') SETTINGS query_plan_optimize_count_from_text_index = 0, text_index_hint_max_selectivity = 0;

SELECT '-- cached and uncached phrase results';
SELECT count() FROM tab WHERE hasPhrase(text, 'beta gamma') SETTINGS use_text_index_postings_cache = 1;
SELECT count() FROM tab WHERE hasPhrase(text, 'beta gamma') SETTINGS use_text_index_postings_cache = 1;
SELECT count() FROM tab WHERE hasPhrase(text, 'beta gamma') SETTINGS use_text_index_postings_cache = 0;
SELECT count() FROM tab_ref WHERE hasPhrase(text, 'beta gamma');

SELECT '-- lightweight deletes';
DELETE FROM tab WHERE id % 3 = 0;
DELETE FROM tab_ref WHERE id % 3 = 0;
SELECT count() FROM tab WHERE hasPhrase(text, 'alpha beta');
SELECT count() FROM tab WHERE hasPhrase(text, 'alpha beta') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab_ref WHERE hasPhrase(text, 'alpha beta');

SELECT '-- posting lists without a block index';
CREATE TABLE tab_none
(
    id UInt32,
    text String,
    INDEX idx text TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1, posting_list_codec = 'none', posting_list_block_size = 256)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS allow_experimental_text_index_phrase_search = 1;
INSERT INTO tab_none SELECT id, text FROM tab_ref;
SELECT count() FROM (EXPLAIN SELECT count() FROM tab_none WHERE hasPhrase(text, 'alpha beta'))
WHERE explain LIKE '%ReadFromTextIndexCount%';
SELECT count() FROM tab_none WHERE hasPhrase(text, 'alpha beta');
SELECT count() FROM tab_none WHERE hasPhrase(text, 'alpha beta') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab_none WHERE hasPhrase(text, 'go go');
SELECT count() FROM tab_none WHERE hasPhrase(text, 'go go') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab_ref WHERE hasPhrase(text, 'go go');

SELECT '-- one part counted in slices by several streams';
-- 400000 rows are 7 chunks, so 3, 4 and 7 streams cut the part into as many slices of whole chunks.
-- A part gets one slice per stream up to twice as many 1048576-row slices as streams, so more rows test nothing more.
-- Every row holds one of the phrases.
CREATE TABLE tab_large
(
    id UInt32,
    text String,
    INDEX idx text TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS allow_experimental_text_index_phrase_search = 1;
CREATE TABLE tab_large_none
(
    id UInt32,
    text String,
    INDEX idx text TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1, posting_list_codec = 'none')
)
ENGINE = MergeTree
ORDER BY id
SETTINGS allow_experimental_text_index_phrase_search = 1;
INSERT INTO tab_large SELECT number, if(number % 3 = 0, 'alpha beta', 'beta alpha') FROM numbers(400000)
SETTINGS max_insert_block_size = 2000000, min_insert_block_size_rows = 2000000, min_insert_block_size_bytes = 0;
INSERT INTO tab_large_none SELECT * FROM tab_large
SETTINGS max_insert_block_size = 2000000, min_insert_block_size_rows = 2000000, min_insert_block_size_bytes = 0;
SELECT count() FROM tab_large WHERE hasPhrase(text, 'alpha beta') SETTINGS max_threads = 4;
SELECT count() FROM tab_large WHERE hasPhrase(text, 'alpha beta') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab_large WHERE hasPhrase(text, 'beta alpha') SETTINGS max_threads = 4;
SELECT count() FROM tab_large_none WHERE hasPhrase(text, 'beta alpha') SETTINGS max_threads = 4;
SELECT count() FROM tab_large_none WHERE hasPhrase(text, 'beta alpha') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab_large WHERE hasPhrase(text, 'alpha beta') SETTINGS max_threads = 3;
SELECT count() FROM tab_large WHERE hasPhrase(text, 'alpha beta') SETTINGS max_threads = 7;
SELECT count() FROM tab_large_none WHERE hasPhrase(text, 'beta alpha') SETTINGS max_threads = 7;

SELECT '-- Nullable';
CREATE TABLE tab_null
(
    id UInt32,
    text Nullable(String),
    INDEX idx text TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1, posting_list_codec = 'pfor')
)
ENGINE = MergeTree
ORDER BY id
SETTINGS allow_experimental_text_index_phrase_search = 1;
INSERT INTO tab_null SELECT number, if(number % 3 = 0, NULL, if(number % 2 = 0, 'alpha beta', 'beta alpha')) FROM numbers(1000);
-- The codec and the selectivity pins keep the reader on positions: its evaluation of `hasPhrase` on a Nullable column throws.
SELECT count() FROM tab_null WHERE hasPhrase(text, 'alpha beta') SETTINGS text_index_hint_max_selectivity = 1;
SELECT count() FROM tab_null WHERE hasPhrase(text, 'alpha beta') SETTINGS query_plan_optimize_count_from_text_index = 0, text_index_hint_max_selectivity = 1;
SELECT count() FROM tab_null WHERE hasPhrase(text, 'alpha beta') SETTINGS use_skip_indexes = 0, query_plan_direct_read_from_text_index = 0;

SELECT '-- a part without the index, then an empty part';
CREATE TABLE tab_partial (id UInt32, text String)
ENGINE = MergeTree
ORDER BY id
SETTINGS allow_experimental_text_index_phrase_search = 1;
SYSTEM STOP MERGES tab_partial;
INSERT INTO tab_partial SELECT number, if(number % 2 = 0, 'alpha beta', 'beta alpha') FROM numbers(1000);
ALTER TABLE tab_partial ADD INDEX idx text TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1);
INSERT INTO tab_partial SELECT 1000 + number, if(number % 4 = 0, 'alpha beta', 'beta alpha') FROM numbers(1000);
SELECT count() FROM (EXPLAIN SELECT count() FROM tab_partial WHERE hasPhrase(text, 'alpha beta'))
WHERE explain LIKE '%ReadFromTextIndexCount%';
SELECT count() FROM tab_partial WHERE hasPhrase(text, 'alpha beta');
SELECT count() FROM tab_partial WHERE hasPhrase(text, 'alpha beta') SETTINGS query_plan_optimize_count_from_text_index = 0;
SYSTEM START MERGES tab_partial;
ALTER TABLE tab_partial DELETE WHERE id >= 1000 SETTINGS mutations_sync = 2;
SELECT count() FROM tab_partial WHERE hasPhrase(text, 'alpha beta');
SELECT count() FROM tab_partial WHERE hasPhrase(text, 'alpha beta') SETTINGS query_plan_optimize_count_from_text_index = 0;

SELECT '-- patch parts';
CREATE TABLE tab_patch
(
    id UInt32,
    text String,
    INDEX idx text TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS allow_experimental_text_index_phrase_search = 1, enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO tab_patch SELECT number, if(number % 2 = 0, 'alpha beta', 'beta alpha') FROM numbers(1000);
UPDATE tab_patch SET text = 'beta alpha' WHERE id < 100;
SELECT count() FROM tab_patch WHERE hasPhrase(text, 'alpha beta');
SELECT count() FROM tab_patch WHERE hasPhrase(text, 'alpha beta') SETTINGS query_plan_optimize_count_from_text_index = 0;

DROP TABLE tab;
DROP TABLE tab_ref;
DROP TABLE tab_none;
DROP TABLE tab_large;
DROP TABLE tab_large_none;
DROP TABLE tab_null;
DROP TABLE tab_partial;
DROP TABLE tab_patch;
