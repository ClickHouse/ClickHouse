-- Tags: no-parallel-replicas
-- `hasAnyTokenLike` and `hasAllTokenLike` after an `ALTER` makes the table's `text_index_dictionary_block_size` far larger than the blocks of an old part.

SET enable_analyzer = 1;
SET use_skip_indexes = 1;
SET use_skip_indexes_on_data_read = 1;
SET query_plan_direct_read_from_text_index = 1;
SET use_text_index_like_evaluation_by_dictionary_scan = 1;
SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS tab;

-- The index has no `dictionary_block_size` argument, so it takes the table setting.
CREATE TABLE tab
(
    id UInt32,
    msg String,
    INDEX idx(msg) TYPE text(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS text_index_dictionary_block_size = 128;

-- 300 tokens in one part: 3 dictionary blocks.
INSERT INTO tab SELECT number, concat('x', toString(number)) FROM numbers(300);

SELECT '-- 128';
SELECT count() FROM tab WHERE hasAnyTokenLike(msg, '%x%') SETTINGS text_index_like_max_matched_tokens = 20000, log_comment = '02346_block_size_alter_128';
SELECT count() FROM tab WHERE hasAnyTokenLike(msg, '%x%') SETTINGS use_skip_indexes = 0;
SELECT count() FROM tab WHERE hasAnyTokenLike(msg, '%1%');
SELECT count() FROM tab WHERE hasAnyTokenLike(msg, '%1%') SETTINGS use_skip_indexes = 0;
SELECT count() FROM tab WHERE hasAllTokenLike(msg, ['%1%', '%9%']);
SELECT count() FROM tab WHERE hasAllTokenLike(msg, ['%1%', '%9%']) SETTINGS use_skip_indexes = 0;
SELECT count() FROM tab WHERE msg LIKE '%x1%';
SELECT count() FROM tab WHERE msg LIKE '%x1%' SETTINGS use_skip_indexes = 0;

ALTER TABLE tab MODIFY SETTING text_index_dictionary_block_size = 18446744073709551615;

SELECT '-- 18446744073709551615';
SELECT count() FROM tab WHERE hasAnyTokenLike(msg, '%x%') SETTINGS text_index_like_max_matched_tokens = 20000, log_comment = '02346_block_size_alter_max';
SELECT count() FROM tab WHERE hasAnyTokenLike(msg, '%x%') SETTINGS use_skip_indexes = 0;
SELECT count() FROM tab WHERE hasAnyTokenLike(msg, '%1%');
SELECT count() FROM tab WHERE hasAnyTokenLike(msg, '%1%') SETTINGS use_skip_indexes = 0;
SELECT count() FROM tab WHERE hasAllTokenLike(msg, ['%1%', '%9%']);
SELECT count() FROM tab WHERE hasAllTokenLike(msg, ['%1%', '%9%']) SETTINGS use_skip_indexes = 0;
SELECT count() FROM tab WHERE msg LIKE '%x1%';
SELECT count() FROM tab WHERE msg LIKE '%x1%' SETTINGS use_skip_indexes = 0;

ALTER TABLE tab MODIFY SETTING text_index_dictionary_block_size = 9223372036854775808;

SELECT '-- 9223372036854775808';
SELECT count() FROM tab WHERE hasAnyTokenLike(msg, '%x%') SETTINGS text_index_like_max_matched_tokens = 20000, log_comment = '02346_block_size_alter_half';
SELECT count() FROM tab WHERE hasAnyTokenLike(msg, '%x%') SETTINGS use_skip_indexes = 0;
SELECT count() FROM tab WHERE hasAnyTokenLike(msg, '%1%');
SELECT count() FROM tab WHERE hasAnyTokenLike(msg, '%1%') SETTINGS use_skip_indexes = 0;
SELECT count() FROM tab WHERE hasAllTokenLike(msg, ['%1%', '%9%']);
SELECT count() FROM tab WHERE hasAllTokenLike(msg, ['%1%', '%9%']) SETTINGS use_skip_indexes = 0;
SELECT count() FROM tab WHERE msg LIKE '%x1%';
SELECT count() FROM tab WHERE msg LIKE '%x1%' SETTINGS use_skip_indexes = 0;

-- A token estimate that overflows counts as more tokens than any cap, so the scan is discarded.
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['TextIndexDiscardPatternScan'] > 0 OR ProfileEvents['TextIndexPatternScanSkippedByCost'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday() AND log_comment LIKE '02346_block_size_alter_%'
ORDER BY log_comment;

DROP TABLE tab;
