-- Tags: no-parallel-replicas
-- The cost check of the text index pattern dictionary scan weighs the bytes of the tokens, not only their number.
-- With the `array` tokenizer a token is a whole value, so a dictionary of a few long tokens is costly to scan,
-- while the primary key keeps a single granule. The scan is skipped, and the result is the same as without it.

SET use_query_condition_cache = 0;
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

INSERT INTO tab SELECT number, concat(randomString(1024), 'needle') FROM numbers(4000);
OPTIMIZE TABLE tab FINAL;

SELECT count() FROM tab WHERE id < 1 AND s LIKE '%needle%' SETTINGS log_comment = 'like';
SELECT count() FROM tab WHERE id < 1 AND s LIKE '%needle%' SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0;

SYSTEM FLUSH LOGS query_log;

SELECT ProfileEvents['TextIndexPatternScanSkippedByCost'] > 0 AS scan_skipped
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'like';

DROP TABLE tab;
