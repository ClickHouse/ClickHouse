-- The `__bloom_sliced_*` hint of a materialized index must reject rows inside a mark, with the index
-- read either before (`use_skip_indexes_on_data_read = 0`) or while reading the data.

SET allow_experimental_bloom_sliced_index = 1;
SET max_threads = 1;
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS hint_rows;
CREATE TABLE hint_rows
(
    id UInt64,
    s String,
    INDEX idx s TYPE bloom_sliced(tokenizer = splitByNonAlpha, bits = 8192, hashes = 4, min_hashes = 4, rows_per_signature = 1)
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 1024, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO hint_rows SELECT number, if(number % 1024 = 1, concat('needle ', repeat('a', 1000)), repeat('b', 1000)) FROM numbers(10240);

SELECT count() FROM hint_rows WHERE hasToken(s, 'needle')
SETTINGS optimize_move_to_prewhere = 0, query_plan_direct_read_from_bloom_sliced_index = 1, use_skip_indexes_on_data_read = 0,
    log_comment = '06070_early';
SELECT count() FROM hint_rows WHERE hasToken(s, 'needle')
SETTINGS optimize_move_to_prewhere = 0, query_plan_direct_read_from_bloom_sliced_index = 1, use_skip_indexes_on_data_read = 1,
    log_comment = '06070_late';

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['RowsSkippedByPrewhereReaders'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('06070_early', '06070_late')
ORDER BY log_comment;

DROP TABLE hint_rows;
