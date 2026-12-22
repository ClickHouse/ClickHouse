-- `LIMIT BY` over a stream sorted by its key remembers the last key of each chunk. For a `LowCardinality`
-- key the remembered column must not keep every key it has seen in its dictionary: with one row per chunk
-- the 1000 keys of 12 KiB below would grow it by about 18 MB. Reading the part takes about as much (its
-- dictionary is read in full), so instead of a fixed memory limit compare the peak memory of each `LIMIT BY`
-- query with the same read without `LIMIT BY`.
-- The number of chunks is kept small: with thread fuzzing every chunk is slow to pass through the pipeline.
-- The part is Wide: reading a Compact part here does not grow the dictionary even without the fix.

SET max_threads = 1, max_block_size = 1, optimize_read_in_order = 1, enable_parallel_replicas = 0, use_columns_cache = 0;

DROP TABLE IF EXISTS t_lc_limit_by;
CREATE TABLE t_lc_limit_by (k LowCardinality(String)) ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 32, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0;
INSERT INTO t_lc_limit_by SELECT repeat(hex(sipHash128(toString(number))), 384) FROM numbers(1000) SETTINGS max_block_size = 256;

SELECT count(), sum(length(k)) FROM (SELECT k FROM t_lc_limit_by ORDER BY k) SETTINGS log_comment = '06251_base';
SELECT count(), sum(length(k)) FROM (SELECT k FROM t_lc_limit_by ORDER BY k LIMIT 1 BY k) SETTINGS log_comment = '06251_asc';
SELECT count(), sum(length(k)) FROM (SELECT k FROM t_lc_limit_by ORDER BY k DESC LIMIT 1 BY k) SETTINGS log_comment = '06251_desc';
SELECT count(), sum(length(k)) FROM (SELECT k FROM t_lc_limit_by ORDER BY k LIMIT -1 BY k) SETTINGS log_comment = '06251_negative';

SYSTEM FLUSH LOGS query_log;

-- Read `system.query_log` with ordinary blocks: one row per block makes this read very slow on a busy server.
SET max_block_size = 65536;

WITH
    (
        SELECT memory_usage FROM system.query_log
        WHERE event_date >= yesterday() AND event_time >= now() - 600
            AND current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06251_base'
    ) AS base
SELECT log_comment, memory_usage - base < 8000000
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600
    AND current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('06251_asc', '06251_desc', '06251_negative')
ORDER BY log_comment;

DROP TABLE t_lc_limit_by;
