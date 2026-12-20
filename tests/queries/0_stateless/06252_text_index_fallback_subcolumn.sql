-- Tags: no-fasttest, no-parallel-replicas
-- no-fasttest: needs the JSON type and the text (full-text) index.
-- no-parallel-replicas: the check at the end reads the fallback counters from the row of each query.

-- A text index on a subcolumn (a JSON path, a Tuple element) evaluates the predicate on that subcolumn
-- when the index cannot answer it: a LIKE whose dictionary scan is cut short, or a phrase that is not
-- selective enough. Results must equal a scan.

SET enable_full_text_index = 1;
SET use_skip_indexes = 1;
SET use_skip_indexes_on_data_read = 1;
SET query_plan_direct_read_from_text_index = 1;
SET use_query_condition_cache = 0;
SET use_text_index_postings_cache = 0;
SET use_text_index_pattern_bypass_cache = 0;
SET use_text_index_like_evaluation_by_dictionary_scan = 1;
SET text_index_like_min_pattern_length = 1;
SET text_index_hint_max_selectivity = 1.;

DROP TABLE IF EXISTS tab_json;
DROP TABLE IF EXISTS tab_tuple;

CREATE TABLE tab_json
(
    id UInt32,
    doc JSON(a.id String),
    INDEX idx doc.a.id TYPE text(tokenizer = array) GRANULARITY 100000000
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 128;

CREATE TABLE tab_tuple
(
    id UInt32,
    t Tuple(s String),
    INDEX idx t.s TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1) GRANULARITY 100000000
)
ENGINE = MergeTree
ORDER BY id
SETTINGS allow_experimental_text_index_phrase_search = 1, index_granularity = 128;

INSERT INTO tab_json SELECT number, concat('{"a":{"id":"actor', toString(number % 100), '"}}') FROM numbers(10000);
INSERT INTO tab_tuple SELECT number, tuple(concat(
    multiIf(number % 8 = 0, 'needle haystack', number % 8 = 4, 'haystack needle', 'hay stack'),
    ' actor', toString(number % 100)))
FROM numbers(10000);

SELECT 'JSON path, LIKE served by the index';
SELECT count() FROM tab_json WHERE doc.a.id LIKE '%actor3%' SETTINGS text_index_like_max_postings_to_read = 1000, log_comment = '06252_json_like_index';
SELECT count() FROM tab_json WHERE doc.a.id LIKE '%actor3%' SETTINGS use_skip_indexes = 0;

SELECT 'JSON path, LIKE evaluated on the subcolumn after the dictionary scan is cut short';
SELECT count() FROM tab_json WHERE doc.a.id LIKE '%actor3%' SETTINGS text_index_like_max_postings_to_read = 1, log_comment = '06252_json_like_overflow';

SELECT 'Tuple element, LIKE evaluated on the subcolumn after the dictionary scan is cut short';
SELECT count() FROM tab_tuple WHERE t.s LIKE '%actor3%' SETTINGS text_index_like_max_postings_to_read = 1, log_comment = '06252_tuple_like_overflow';
SELECT count() FROM tab_tuple WHERE t.s LIKE '%actor3%' SETTINGS use_skip_indexes = 0;

SELECT 'Tuple element, phrase evaluated on the subcolumn because it is not selective enough';
SELECT count(), sum(id) FROM tab_tuple WHERE hasPhrase(t.s, 'needle haystack') SETTINGS text_index_hint_max_selectivity = 0., log_comment = '06252_tuple_phrase_selectivity';
SELECT count(), sum(id) FROM tab_tuple WHERE hasPhrase(t.s, 'needle haystack') SETTINGS use_skip_indexes = 0;

SELECT 'Which queries took the fallback';
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['TextIndexDiscardPatternScan'] > 0, ProfileEvents['TextIndexPhraseFallbacks'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday() AND startsWith(log_comment, '06252_')
    AND NOT startsWith(log_comment, '06252_text_index_fallback_subcolumn')
ORDER BY log_comment;

DROP TABLE tab_json;
DROP TABLE tab_tuple;
