-- Tags: no-parallel-replicas
-- no-parallel-replicas: the assertions below read ProfileEvents of the initiator query.

-- `bm25()` needs the document frequencies in all parts, so it looks up its tokens in the dictionaries of the text index also
-- in the parts that the filter prunes. Like the analysis of the index, the lookup does not read a dictionary block for a token
-- that sorts before the first token of the dictionary, and counts the bytes it reads in `TextIndexDictionaryBytesRead`.

SET enable_analyzer = 1;
SET allow_experimental_bm25_scoring = 1;
SET query_plan_direct_read_from_text_index = 1;
SET use_skip_indexes = 1;
SET use_skip_indexes_on_data_read = 1;
SET use_query_condition_cache = 0;
SET use_text_index_tokens_cache = 0;
SET max_threads = 1;
SET log_queries = 1;
SET log_profile_events = 1;

DROP TABLE IF EXISTS tab;

-- `dictionary_block_size = 4` with the 12 tokens below gives 3 dictionary blocks, which start with 'toaa0', 'tobb0' and 'tocc0'.
CREATE TABLE tab
(
    p UInt8,
    id UInt32,
    body String,
    INDEX idx_body(body) TYPE text(tokenizer = 'splitByNonAlpha', posting_list_codec = 'bitpacking', dictionary_block_size = 4, scoring = 'bm25')
)
ENGINE = MergeTree
PARTITION BY p
ORDER BY id
SETTINGS index_granularity = 4, allow_experimental_text_index_scoring = 1;

INSERT INTO tab
SELECT p, number, concat('to', ['aa', 'bb', 'cc'][intDiv(number, 4) + 1], toString(number % 4))
FROM numbers(12) ARRAY JOIN [0, 1] AS p;

SELECT count() FROM tab WHERE p = 0 AND hasAnyTokens(body, ['tocc1']) AND NOT ignore(id) SETTINGS log_comment = 'filter';

SELECT count(), min(score) > 0
FROM (SELECT bm25() AS score FROM tab WHERE p = 0 AND hasAnyTokens(body, ['tocc1']))
SETTINGS log_comment = 'bm25';

SELECT count(), min(score) > 0
FROM (SELECT bm25() AS score FROM tab WHERE p = 0 AND hasAnyTokens(body, ['aaaa', 'tocc1']))
SETTINGS log_comment = 'bm25, token below the dictionary';

SYSTEM FLUSH LOGS query_log;

-- `filter` reads the block of 'tocc1' in one part, the other queries read the same block in both parts.
SELECT
    log_comment,
    ProfileEvents['TextIndexReadDictionaryBlocks'] AS blocks,
    ProfileEvents['TextIndexDictionaryBytesRead'] = blocks * anyIf(ProfileEvents['TextIndexDictionaryBytesRead'], log_comment = 'filter') OVER () AS all_bytes_counted
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600
    AND current_database = currentDatabase()
    AND type = 'QueryFinish'
    AND log_comment IN ('filter', 'bm25', 'bm25, token below the dictionary')
ORDER BY log_comment;

DROP TABLE tab;
