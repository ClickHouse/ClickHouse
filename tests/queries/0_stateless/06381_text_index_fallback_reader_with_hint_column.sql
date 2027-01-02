-- Tags: no-parallel-replicas
-- no-parallel-replicas: direct read from the text index is not compatible with parallel replicas.

-- A direct read of a text index can serve several predicates of one query from the same index at once.
-- `hasPhrase` with `support_phrase_search` is read exactly, so when the phrase is not selective enough the
-- reader evaluates the original predicate on the physical column instead. `col = 'value'` on a tokenizing
-- index is only a hint: the index narrows the rows and the original equality still runs. The reader of the
-- index therefore holds both kinds of column at once, and the fallback it builds must cover only the exact
-- predicate while the hint column is skipped.
-- The index is only an optimization, so both results must equal the result of the same query without the
-- index: `hasPhrase` matches the rows whose tokens contain the phrase and `=` matches the equal rows.
-- Expected behaviour: `hasPhrase` in docs/reference/functions/regular-functions/string-search-functions.mdx
-- (the FunctionDocumentation of src/Functions/hasPhrase.cpp): 1 when the phrase is found as a consecutive
-- token sequence, 0 otherwise.

SET enable_full_text_index = 1;
SET use_skip_indexes = 1;
SET use_skip_indexes_on_data_read = 1;
SET query_plan_direct_read_from_text_index = 1;
SET query_plan_text_index_add_hint = 1;
SET use_query_condition_cache = 0;
SET use_text_index_postings_cache = 0;
-- The phrase is read exactly only while it is selective enough; 0 always takes the fallback instead.
SET text_index_hint_max_selectivity = 0.;

DROP TABLE IF EXISTS tab;

CREATE TABLE tab
(
    id UInt32,
    msg String,
    INDEX idx msg TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS allow_experimental_text_index_phrase_search = 1, index_granularity = 64, min_bytes_for_wide_part = 0;

INSERT INTO tab SELECT
    number,
    concat(multiIf(number % 8 = 0, 'needle haystack', number % 8 = 4, 'haystack needle', 'hay stack'), ' actor', toString(number % 100))
FROM numbers(1024);

SELECT 'phrase with a fallback and an equality hint on the same index';
SELECT count(), sum(id) FROM tab
WHERE hasPhrase(msg, 'needle haystack') AND msg = 'needle haystack actor0'
SETTINGS log_comment = 'hint_and_fallback_06381';

-- The reader of a read task that carries a map of the requested marks hands that map to the fallback reader.
SELECT count(), sum(id) FROM tab
WHERE hasPhrase(msg, 'needle haystack') AND msg = 'needle haystack actor0'
SETTINGS use_reader_executor = 1, log_comment = 'hint_and_fallback_reader_executor_06381';

SELECT 'the same query without the index';
SELECT count(), sum(id) FROM tab
WHERE hasPhrase(msg, 'needle haystack') AND msg = 'needle haystack actor0'
SETTINGS use_skip_indexes = 0;

SELECT 'the phrase of each query took the fallback';
SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['TextIndexPhraseFallbacks'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday()
    AND startsWith(log_comment, 'hint_and_fallback')
ORDER BY log_comment;

DROP TABLE tab;
