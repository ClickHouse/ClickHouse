-- Tags: no-parallel-replicas, no-random-merge-tree-settings
-- The LIKE dictionary scan of a text index is skipped for a part when matching the tokens of its dictionary
-- blocks costs more than filtering the readable rows, e.g. when every short row has a token of its own.

SET use_query_condition_cache = 0;
SET use_skip_indexes = 1;
SET use_text_index_like_evaluation_by_dictionary_scan = 1;
SET use_text_index_for_substring_search = 1;

DROP TABLE IF EXISTS short_rows;
DROP TABLE IF EXISTS long_rows;

-- A token of its own in every row, in short and in long rows.
CREATE TABLE short_rows (id UInt64, s String, INDEX idx(s) TYPE text(tokenizer = splitByNonAlpha, dictionary_block_size = 1024))
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

CREATE TABLE long_rows (id UInt64, s String, INDEX idx(s) TYPE text(tokenizer = splitByNonAlpha, dictionary_block_size = 1024))
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO short_rows SELECT number, concat('toxx', toString(number), ' the quick brown fox jumps over the lazy dog') FROM numbers(100000);
INSERT INTO long_rows SELECT number, concat('toxx', toString(number), repeat(' the quick brown fox jumps over the lazy dog', 4)) FROM numbers(100000);

-- Short rows: the scan is skipped, the result is the same as without the scan.
SELECT count() FROM short_rows WHERE s LIKE '%toxx12%' SETTINGS log_comment = 'short like';
SELECT count() FROM short_rows WHERE position(s, 'toxx12') > 0 SETTINGS log_comment = 'short position';
SELECT count() FROM short_rows WHERE s LIKE '%toxx12%' SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0;

-- Long rows: the scan is kept for the whole table and skipped when the primary key leaves a fifth of it.
SELECT count() FROM long_rows WHERE s LIKE '%toxx12%' SETTINGS log_comment = 'long like';
SELECT count() FROM long_rows WHERE id < 20000 AND s LIKE '%toxx12%' SETTINGS log_comment = 'long like id range';
SELECT count() FROM long_rows WHERE id < 20000 AND s LIKE '%toxx12%' SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0;

SYSTEM FLUSH LOGS query_log;

SELECT
    log_comment,
    ProfileEvents['TextIndexPatternScanSkippedByCost'] > 0 AS scan_skipped,
    ProfileEvents['TextIndexReadDictionaryBlocks'] > 0 AS dictionary_read
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('short like', 'short position', 'long like', 'long like id range')
ORDER BY log_comment;

DROP TABLE short_rows;
DROP TABLE long_rows;
