-- Tags: no-parallel-replicas
-- The cost check of the text index pattern dictionary scan must not reject the scan of a small dictionary only because
-- its first token is long: tokens are ordered by their bytes and not by their lengths, and a dictionary block may hold
-- far fewer tokens than the dictionary block size. Here the dictionary has two tokens of about 32 KiB in total, so the
-- scan is cheap and is not skipped even though the primary key keeps a single granule.

SET use_query_condition_cache = 0;
SET optimize_move_to_prewhere = 0;
SET use_text_index_like_evaluation_by_dictionary_scan = 1;

DROP TABLE IF EXISTS tab;

CREATE TABLE tab
(
    id UInt64,
    s String,
    INDEX idx(s) TYPE text(tokenizer = array, dictionary_block_size = 8192)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, index_granularity = 128;

INSERT INTO tab SELECT number, if(number = 0, concat(repeat('a', 32768), 'needle'), 'zzcommon message with repeated words')
FROM numbers(10000)
SETTINGS max_insert_block_size = 1000000, min_insert_block_size_rows = 1000000, min_insert_block_size_bytes = 0;
OPTIMIZE TABLE tab FINAL;

SELECT count() FROM tab WHERE id < 1 AND s LIKE '%needle%' SETTINGS log_comment = 'like';
SELECT count() FROM tab WHERE id < 1 AND s LIKE '%needle%' SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0;

SYSTEM FLUSH LOGS query_log;

SELECT
    ProfileEvents['TextIndexPatternScanSkippedByCost'] AS scan_skipped,
    ProfileEvents['TextIndexReadDictionaryBlocks'] > 0 AS dictionary_read
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'like';

DROP TABLE tab;
