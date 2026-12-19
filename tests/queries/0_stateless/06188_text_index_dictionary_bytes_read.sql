-- Tags: no-parallel-replicas
-- no-parallel-replicas: the assertions below read ProfileEvents of the initiator query.

-- Tests that `TextIndexDictionaryBytesRead` counts the compressed bytes of every text index dictionary block
-- that a query reads: by an exact token lookup, which reads the block holding the token, and by a LIKE
-- dictionary scan, which reads all blocks. The bytes of a full scan are the sum of the bytes of each block.

SET use_skip_indexes = 1;
SET use_skip_indexes_on_data_read = 1;
SET use_text_index_like_evaluation_by_dictionary_scan = 1;
SET text_index_like_min_pattern_length = 4;
SET use_text_index_tokens_cache = 0;
SET query_plan_direct_read_from_text_index = 0;
SET use_query_condition_cache = 0;
SET optimize_rewrite_like_perfect_affix = 0;
SET max_threads = 1;
SET log_queries = 1;
SET log_profile_events = 1;

DROP TABLE IF EXISTS tab;

-- dictionary_block_size = 4 with the 12 tokens below gives 3 dictionary blocks whose first tokens are
-- 'toaa0', 'tobb0' and 'tocc0'.
CREATE TABLE tab
(
    id UInt32,
    message String,
    INDEX idx(message) TYPE text(tokenizer = splitByNonAlpha, dictionary_block_size = 4) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 4;

INSERT INTO tab SELECT number, concat('to', ['aa', 'bb', 'cc'][intDiv(number, 4) + 1], toString(number % 4)) FROM numbers(12);
OPTIMIZE TABLE tab FINAL;

SELECT 'first block', groupArray(id) FROM tab WHERE hasToken(message, 'toaa1') SETTINGS log_comment = '06188_first';
SELECT 'middle block', groupArray(id) FROM tab WHERE hasToken(message, 'tobb1') SETTINGS log_comment = '06188_middle';
SELECT 'last block', groupArray(id) FROM tab WHERE hasToken(message, 'tocc1') SETTINGS log_comment = '06188_last';
SELECT 'below the dictionary', groupArray(id) FROM tab WHERE hasToken(message, 'aaaa') SETTINGS log_comment = '06188_below';
SELECT 'scan', groupArray(id) FROM tab WHERE message LIKE '%obb1%' SETTINGS log_comment = '06188_scan';

SYSTEM FLUSH LOGS query_log;

DROP VIEW IF EXISTS stats;
CREATE VIEW stats AS
SELECT
    log_comment,
    ProfileEvents['TextIndexReadDictionaryBlocks'] AS blocks,
    ProfileEvents['TextIndexDictionaryBytesRead'] AS bytes
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND current_database = currentDatabase()
  AND type = 'QueryFinish' AND log_comment IN ('06188_first', '06188_middle', '06188_last', '06188_below', '06188_scan');

SELECT log_comment, blocks, bytes > 0 FROM stats ORDER BY log_comment;

SELECT 'scan reads the sum of the blocks',
    (SELECT bytes FROM stats WHERE log_comment = '06188_scan')
    = (SELECT sum(bytes) FROM stats WHERE log_comment IN ('06188_first', '06188_middle', '06188_last'));

DROP VIEW stats;
DROP TABLE tab;
