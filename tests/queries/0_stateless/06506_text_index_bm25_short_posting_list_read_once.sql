-- Tags: no-parallel-replicas

-- A posting list of 7-12 rows is stored uncompressed. With `bm25()` it is read once: the analysis
-- of the index reads the term frequencies together with the row ids and the scoring reuses them.

SET enable_analyzer = 1;
SET allow_experimental_bm25_scoring = 1;
SET query_plan_direct_read_from_text_index = 1;
SET use_skip_indexes_on_data_read = 1;
SET use_query_condition_cache = 0;
SET use_text_index_postings_cache = 0;
SET max_threads = 1;
SET log_queries = 1;
SET log_profile_events = 1;

DROP TABLE IF EXISTS tab;

CREATE TABLE tab
(
    id UInt32,
    body String,
    INDEX idx_body(body) TYPE text(tokenizer = 'splitByNonAlpha', posting_list_codec = 'bitpacking', scoring = 'bm25')
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 16, allow_experimental_text_index_scoring = 1;

-- `once` and `twice` are in the same number of rows (10), and `twice` has two occurrences in each of them.
INSERT INTO tab
SELECT number, multiIf(number % 100 = 7, 'once filler filler', number % 100 = 8, 'twice twice filler', 'filler filler filler')
FROM numbers(1000);

SELECT count(), uniqExact(score), min(score) > 0
FROM (SELECT bm25() AS score FROM tab WHERE hasToken(body, 'once'))
SETTINGS log_comment = '{"q":"once"}';

SELECT count(), uniqExact(score), min(score) > 0
FROM (SELECT bm25() AS score FROM tab WHERE hasToken(body, 'twice'))
SETTINGS log_comment = '{"q":"twice"}';

-- The term frequencies are taken into account.
SELECT (SELECT max(bm25()) FROM tab WHERE hasToken(body, 'twice')) > (SELECT max(bm25()) FROM tab WHERE hasToken(body, 'once'));

-- The row ids and the weights are separate entries of the postings cache. The row ids cached by a query without `bm25()`
-- are reused by the scoring, so only `twice` is read again: all weights of `once` are 1, and they are not stored.
SET use_text_index_postings_cache = 1;

SELECT count() FROM tab WHERE hasToken(body, 'once') AND NOT ignore(id);
SELECT count() FROM tab WHERE hasToken(body, 'twice') AND NOT ignore(id);

SELECT count(), uniqExact(score), min(score) > 0
FROM (SELECT bm25() AS score FROM tab WHERE hasToken(body, 'once'))
SETTINGS log_comment = '{"q":"once, cached row ids"}';

SELECT count(), uniqExact(score), min(score) > 0
FROM (SELECT bm25() AS score FROM tab WHERE hasToken(body, 'twice'))
SETTINGS log_comment = '{"q":"twice, cached row ids"}';

SELECT count(), uniqExact(score), min(score) > 0
FROM (SELECT bm25() AS score FROM tab WHERE hasToken(body, 'twice'))
SETTINGS log_comment = '{"q":"twice, cached row ids and weights"}';

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['TextIndexReadPostings']
FROM system.query_log
WHERE event_date >= yesterday()
    AND event_time >= now() - 600
    AND current_database = currentDatabase()
    AND type = 'QueryFinish'
    AND log_comment LIKE '{"q":%'
ORDER BY log_comment;

DROP TABLE tab;
