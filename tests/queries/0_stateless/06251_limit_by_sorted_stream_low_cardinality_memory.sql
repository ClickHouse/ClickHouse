-- `LIMIT BY` over a stream sorted by its key remembers the last key of each chunk. For a `LowCardinality`
-- key the remembered column must not keep every key it has seen in its dictionary: with one row per chunk
-- the 100000 keys of 256 bytes below would grow it to about 60 MB, while reading them takes about 30 MB.
-- The granularity is fixed: each granule of a `LowCardinality` column with unique keys carries its own keys,
-- which are read in full, so with randomized large granules reading alone would exceed the limit.
-- The part is Wide: reading a Compact part here does not grow the dictionary even without the fix.

SET max_threads = 1, max_block_size = 1, optimize_read_in_order = 1, enable_parallel_replicas = 0, use_columns_cache = 0;

DROP TABLE IF EXISTS t_lc_limit_by;
CREATE TABLE t_lc_limit_by (k LowCardinality(String)) ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 1024, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0;
INSERT INTO t_lc_limit_by SELECT repeat(hex(sipHash128(toString(number))), 8) FROM numbers(100000) SETTINGS max_block_size = 65536;

SELECT count() FROM (SELECT k FROM t_lc_limit_by ORDER BY k LIMIT 1 BY k) SETTINGS max_memory_usage = '45M';
SELECT count() FROM (SELECT k FROM t_lc_limit_by ORDER BY k DESC LIMIT 1 BY k) SETTINGS max_memory_usage = '45M';
SELECT count() FROM (SELECT k FROM t_lc_limit_by ORDER BY k LIMIT -1 BY k) SETTINGS max_memory_usage = '45M';

DROP TABLE t_lc_limit_by;
