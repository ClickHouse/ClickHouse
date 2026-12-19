-- Tags: no-parallel-replicas
-- The cost check of the text index pattern dictionary scan needs the size of the indexed columns.
-- `Compact` parts record only the total size of all columns, which is used as the estimate instead.
-- With the `array` tokenizer a token is a whole value, so a dictionary of long tokens is costly to scan,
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
SETTINGS min_bytes_for_wide_part = '1Gi', min_rows_for_wide_part = 1000000000, index_granularity = 128;

INSERT INTO tab SELECT number, concat(repeat('x', 4096), hex(cityHash64(number)), 'needle') FROM numbers(4000);
OPTIMIZE TABLE tab FINAL;

SELECT part_type FROM system.parts WHERE database = currentDatabase() AND table = 'tab' AND active;

SELECT count() FROM tab WHERE id < 1 AND position(s, 'needle') > 0 SETTINGS log_comment = 'position';
SELECT count() FROM tab WHERE id < 1 AND position(s, 'needle') > 0 SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0;

SYSTEM FLUSH LOGS query_log;

SELECT ProfileEvents['TextIndexPatternScanSkippedByCost'] > 0 AS scan_skipped
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'position';

DROP TABLE tab;
