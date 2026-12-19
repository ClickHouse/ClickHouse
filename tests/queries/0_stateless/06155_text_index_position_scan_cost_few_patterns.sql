-- Tags: no-parallel-replicas

-- The cost check of the text index pattern dictionary scan must count that the scan matches the dictionary bytes
-- separately for every pattern, and that the filter reads the rows only once for all patterns. With a few `position`
-- patterns over a column of distinct values, the dictionary is as large as the column, so the scan is skipped.

DROP TABLE IF EXISTS tab;

CREATE TABLE tab (id UInt64, s String, INDEX idx s TYPE text(tokenizer = array))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, index_granularity = 8192, index_granularity_bytes = '10Mi';

INSERT INTO tab SELECT number, concat('row', hex(cityHash64(number))) FROM numbers(100000)
SETTINGS max_insert_block_size = 1000000, min_insert_block_size_rows = 1000000, min_insert_block_size_bytes = 0;
OPTIMIZE TABLE tab FINAL;

SELECT count() FROM tab
WHERE position(s, 'nomatch0000') > 0 OR position(s, 'nomatch0001') > 0 OR position(s, 'nomatch0002') > 0 OR position(s, 'nomatch0003') > 0
    OR position(s, 'nomatch0004') > 0 OR position(s, 'nomatch0005') > 0 OR position(s, 'nomatch0006') > 0 OR position(s, 'nomatch0007') > 0
    OR position(s, 'nomatch0008') > 0 OR position(s, 'nomatch0009') > 0 OR position(s, 'nomatch0010') > 0 OR position(s, 'nomatch0011') > 0
    OR position(s, 'nomatch0012') > 0 OR position(s, 'nomatch0013') > 0 OR position(s, 'nomatch0014') > 0 OR position(s, 'nomatch0015') > 0
SETTINGS use_query_condition_cache = 0, use_text_index_like_evaluation_by_dictionary_scan = 1, log_comment = '06155_few_patterns';

SYSTEM FLUSH LOGS query_log;

SELECT ProfileEvents['TextIndexPatternScanSkippedByCost'] AS scan_skipped
FROM system.query_log
WHERE type = 'QueryFinish' AND current_database = currentDatabase() AND log_comment = '06155_few_patterns'
    AND event_date >= yesterday() AND event_time >= now() - 600;

DROP TABLE tab;
