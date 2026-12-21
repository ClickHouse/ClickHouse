-- Tags: no-parallel-replicas, no-random-merge-tree-settings
-- The LIKE dictionary scan of a text index is skipped for a part when matching the tokens of its dictionary
-- blocks costs more than filtering the readable rows, e.g. when every short row has a token of its own.

SET use_query_condition_cache = 0;
SET use_skip_indexes = 1;
SET use_text_index_like_evaluation_by_dictionary_scan = 1;
SET use_text_index_for_substring_search = 1;

DROP TABLE IF EXISTS short_rows;
DROP TABLE IF EXISTS long_rows;
DROP TABLE IF EXISTS short_rows_compact;
DROP TABLE IF EXISTS short_rows_small;
DROP TABLE IF EXISTS long_rows_altered;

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

-- A compact part, whose column sizes are not known one by one, and a small wide part: the scan is skipped.
CREATE TABLE short_rows_compact (id UInt64, s String, INDEX idx(s) TYPE text(tokenizer = splitByNonAlpha, dictionary_block_size = 1024))
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;

CREATE TABLE short_rows_small (id UInt64, s String, INDEX idx(s) TYPE text(tokenizer = splitByNonAlpha, dictionary_block_size = 1024))
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO short_rows_compact SELECT number, concat('toxx', toString(number), ' the quick brown fox jumps over the lazy dog') FROM numbers(100000);
INSERT INTO short_rows_small SELECT number, concat('toxx', toString(number), ' the quick brown fox jumps over the lazy dog') FROM numbers(20000);

SELECT count() FROM short_rows_compact WHERE s LIKE '%toxx12%' SETTINGS log_comment = 'compact short like';
SELECT count() FROM short_rows_small WHERE s LIKE '%toxx12%' SETTINGS log_comment = 'small short like';
SELECT count() FROM short_rows_small WHERE s LIKE '%toxx12%' SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0;

-- Long rows whose index takes the block size from the table setting: changing it does not change the decision for the
-- part already written, also when it is raised to the maximum.
CREATE TABLE long_rows_altered (id UInt64, s String, INDEX idx(s) TYPE text(tokenizer = splitByNonAlpha))
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, text_index_dictionary_block_size = 512;

INSERT INTO long_rows_altered SELECT number, concat('toxx', toString(number), repeat(' the quick brown fox jumps over the lazy dog', 4)) FROM numbers(100000);

SELECT count() FROM long_rows_altered WHERE s LIKE '%toxx12%' SETTINGS log_comment = 'altered block size like 1';
ALTER TABLE long_rows_altered MODIFY SETTING text_index_dictionary_block_size = 8192;
SELECT count() FROM long_rows_altered WHERE s LIKE '%toxx12%' SETTINGS log_comment = 'altered block size like 2';
ALTER TABLE long_rows_altered MODIFY SETTING text_index_dictionary_block_size = 18446744073709551615;
SELECT count() FROM long_rows_altered WHERE s LIKE '%toxx12%' SETTINGS log_comment = 'altered block size like 3';

SYSTEM FLUSH LOGS query_log;

SELECT
    log_comment,
    ProfileEvents['TextIndexPatternScanSkippedByCost'] > 0 AS scan_skipped,
    ProfileEvents['TextIndexReadDictionaryBlocks'] > 0 AS dictionary_read
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('short like', 'short position', 'long like', 'long like id range', 'compact short like', 'small short like', 'altered block size like 1', 'altered block size like 2', 'altered block size like 3')
ORDER BY log_comment;

DROP TABLE short_rows;
DROP TABLE long_rows;
DROP TABLE short_rows_compact;
DROP TABLE short_rows_small;
DROP TABLE long_rows_altered;
