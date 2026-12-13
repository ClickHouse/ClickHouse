-- Tags: no-parallel-replicas
-- The cost check of the text index pattern dictionary scan estimates the decoded bytes of the tokens, not only their
-- compressed bytes. With the `array` tokenizer a token is a whole value, and long values with a long common prefix are
-- front coded into a dictionary of few compressed bytes, which still takes many bytes to decode and match. The primary
-- key keeps a single granule, so the scan is skipped, and the result is the same as without it.
-- The estimate is taken from the first token of each block, so when a block starts with a short token, the scan starts,
-- but stops as soon as the decoded tokens exceed the cost of the readable rows.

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

INSERT INTO tab SELECT number, concat(repeat('x', 8192), hex(cityHash64(number)), 'needle') FROM numbers(1000)
SETTINGS max_insert_block_size = 1000000, min_insert_block_size_rows = 1000000, min_insert_block_size_bytes = 0;
OPTIMIZE TABLE tab FINAL;

SELECT count() FROM tab WHERE id < 1 AND position(s, 'needle') > 0 SETTINGS log_comment = 'position';
SELECT count() FROM tab WHERE id < 1 AND position(s, 'needle') > 0 SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0;

SYSTEM FLUSH LOGS query_log;

SELECT ProfileEvents['TextIndexPatternScanSkippedByCost'] > 0 AS scan_skipped
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'position';

-- The same with one short value, which becomes the first token of the dictionary block.
INSERT INTO tab VALUES (1000000, 'a');
OPTIMIZE TABLE tab FINAL;

SELECT count() FROM tab WHERE id < 1 AND position(s, 'needle') > 0 SETTINGS log_comment = 'position short first token';
SELECT count() FROM tab WHERE id < 1 AND position(s, 'needle') > 0 SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0;
SELECT count() FROM tab WHERE position(s, 'needle') > 0;

SYSTEM FLUSH LOGS query_log;

SELECT ProfileEvents['TextIndexPatternScanSkippedByCost'] > 0 AS scan_skipped
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'position short first token';

DROP TABLE tab;
