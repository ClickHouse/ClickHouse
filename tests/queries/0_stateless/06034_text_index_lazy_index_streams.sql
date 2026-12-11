-- Tags: no-parallel-replicas, no-random-detach
-- no-parallel-replicas: the count from the text index is not used with parallel replicas.
-- Tag no-random-detach: the reattach hook reads the metadata files of `tab` and `tab_ref` inside the checked queries,
--   so `FileOpen` of the reads answered from the caches is 2 instead of 0

-- A text index read opens its `.idx` file only on a header cache miss, and its `.pos` file only for a phrase search.

SET enable_full_text_index = 1;
SET use_skip_indexes = 1;
SET query_plan_direct_read_from_text_index = 1;
SET optimize_trivial_count_query = 1;
SET query_plan_optimize_count_from_text_index = 1;
SET max_rows_to_group_by = 0; -- make_distributed_plan rejects a nonzero limit
SET make_distributed_plan = 0;
SET serialize_query_plan = 0;
SET text_index_hint_max_selectivity = 1.;
SET use_query_condition_cache = 0;
SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;
SET use_text_index_header_cache = 1;
SET use_text_index_tokens_cache = 1;
SET use_text_index_postings_cache = 1;
SET load_marks_asynchronously = 0; -- an async prefetch of the marks would open the marks files after another test clears the mark cache

DROP TABLE IF EXISTS tab_ref;
DROP TABLE IF EXISTS tab;

CREATE TABLE tab_ref (id UInt64, text String) ENGINE = MergeTree ORDER BY id;

CREATE TABLE tab
(
    id UInt64,
    text String,
    INDEX idx(text) TYPE text(tokenizer = splitByNonAlpha, posting_list_codec = 'pfor', support_phrase_search = 1)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS allow_experimental_text_index_phrase_search = 1;

SYSTEM STOP MERGES tab;

INSERT INTO tab_ref SELECT number, multiIf(number % 1000 = 7, 'rare word', number % 3 = 0, 'alpha beta gamma', number % 3 = 1, 'beta alpha delta', 'gamma delta alpha beta') FROM numbers(3000);
INSERT INTO tab SELECT * FROM tab_ref WHERE id < 1000;
INSERT INTO tab SELECT * FROM tab_ref WHERE id >= 1000 AND id < 2000;
INSERT INTO tab SELECT * FROM tab_ref WHERE id >= 2000;

SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'tab' AND active;

SELECT '-- count from the text index';
SELECT count() FROM (EXPLAIN SELECT count() FROM tab WHERE hasToken(text, 'alpha')) WHERE explain LIKE '%ReadFromTextIndexCount%';
SELECT count() FROM tab_ref WHERE hasToken(text, 'alpha');
SELECT count() FROM tab WHERE hasToken(text, 'alpha');
SELECT count() FROM tab WHERE hasToken(text, 'alpha');
SELECT count() FROM tab WHERE hasToken(text, 'alpha') SETTINGS use_text_index_header_cache = 0, use_text_index_tokens_cache = 0;
SELECT count() FROM tab WHERE hasToken(text, 'alpha') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab_ref WHERE hasToken(text, 'rare');
SELECT count() FROM tab WHERE hasToken(text, 'rare');
SELECT count() FROM tab WHERE hasToken(text, 'missing');

SELECT '-- direct read of a token search on an index with positions';
SELECT groupArray(id) FROM (SELECT id FROM tab_ref WHERE hasToken(text, 'rare') ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(text, 'rare') ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(text, 'rare') ORDER BY id SETTINGS use_text_index_header_cache = 0, use_text_index_tokens_cache = 0, use_text_index_postings_cache = 0);
SELECT count(), sum(id) FROM tab_ref WHERE hasToken(text, 'gamma');
SELECT count(), sum(id) FROM tab WHERE hasToken(text, 'gamma');
SELECT count(), sum(id) FROM tab WHERE hasToken(text, 'gamma') SETTINGS use_text_index_header_cache = 0, use_text_index_tokens_cache = 0, use_text_index_postings_cache = 0;

SELECT '-- phrase search reads the positions';
SELECT count(), sum(id) FROM tab_ref WHERE hasPhrase(text, 'alpha beta');
SELECT count(), sum(id) FROM tab WHERE hasPhrase(text, 'alpha beta') SETTINGS log_comment = '06034_phrase';
SELECT count(), sum(id) FROM tab WHERE hasPhrase(text, 'alpha beta');
SELECT count(), sum(id) FROM tab_ref WHERE hasPhrase(text, 'beta alpha');
SELECT count(), sum(id) FROM tab WHERE hasPhrase(text, 'beta alpha') SETTINGS use_text_index_header_cache = 0, use_text_index_tokens_cache = 0, use_text_index_postings_cache = 0;
SELECT count(), sum(id) FROM tab WHERE hasPhrase(text, 'beta alpha');

SELECT '-- a read answered from the caches opens no file';
SELECT count() FROM tab WHERE hasToken(text, 'alpha') SETTINGS log_comment = '06034_count' FORMAT Null;
SELECT count() FROM tab WHERE hasToken(text, 'rare') SETTINGS query_plan_optimize_count_from_text_index = 0, log_comment = '06034_token' FORMAT Null;

SYSTEM FLUSH LOGS query_log;

-- A cache miss (e.g. another test dropped the caches) opens files, so then nothing is checked.
SELECT
    log_comment,
    if(ProfileEvents['TextIndexHeaderCacheMisses'] + ProfileEvents['TextIndexTokensCacheMisses'] + ProfileEvents['TextIndexPostingsCacheMisses'] + ProfileEvents['MarkCacheMisses'] = 0, ProfileEvents['FileOpen'], 0)
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600
    AND current_database = currentDatabase()
    AND type = 'QueryFinish'
    AND log_comment IN ('06034_count', '06034_token')
ORDER BY log_comment;

SELECT log_comment, ProfileEvents['TextIndexPositionsBlocksRead'] > 0
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600
    AND current_database = currentDatabase()
    AND type = 'QueryFinish'
    AND log_comment = '06034_phrase';

DROP TABLE tab_ref;
DROP TABLE tab;
