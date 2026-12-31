-- Tags: no-parallel
-- no-parallel: the repeat read must find what the first read wrote to the columns cache, which is server-wide.
-- `SYSTEM DROP COLUMNS CACHE` drops the entries of every test, and the tests that fill the cache at the same time
-- lower its admission probability, so that the first read may write nothing to it.

-- Like 06145_columns_cache_read_stopped_by_limit, but the probe side of a JOIN is read by `SealGatedReadTransform`
-- instead of `MergeTreeSource`: when `LIMIT` stops the read inside a stripe, the granules read so far are still
-- written to the columns cache, so that the repeat query finds them.

DROP TABLE IF EXISTS t_columns_cache_gated_probe;
DROP TABLE IF EXISTS t_columns_cache_gated_build;

CREATE TABLE t_columns_cache_gated_probe (k UInt64, v String) ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 8192, index_granularity_bytes = 0, min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;
INSERT INTO t_columns_cache_gated_probe SELECT intDiv(number, 8192), leftPad(toString(number), 128, '0') FROM numbers(200000);

CREATE TABLE t_columns_cache_gated_build (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_columns_cache_gated_build SELECT number * 4 FROM numbers(7);

SET enable_join_runtime_filters = 1, enable_join_seal_gated_reading = 1;
SET query_plan_optimize_join_order_randomize = 0, query_plan_join_swap_table = 'false', query_plan_optimize_lazy_materialization = 0;
-- `clickhouse-test` randomizes the reads from and writes to the columns cache: the repeat read hits only with both.
SET use_columns_cache = 1, enable_reads_from_columns_cache = 1, enable_writes_to_columns_cache = 1;
SET max_threads = 1, max_block_size = 8192, preferred_block_size_bytes = 0;
SET enable_parallel_replicas = 0;

-- The tests that ran before may have lowered the admission probability of the cache; dropping the cache resets it.
SYSTEM DROP COLUMNS CACHE;

SELECT count(), sum(length(v))
FROM (SELECT p.v FROM t_columns_cache_gated_probe AS p JOIN t_columns_cache_gated_build AS b ON p.k = b.k LIMIT 1);

SELECT sum(rows) > 0
FROM system.columns_cache
WHERE database = currentDatabase() AND table = 't_columns_cache_gated_probe' AND column = 'v';

DROP TABLE t_columns_cache_gated_probe;
DROP TABLE t_columns_cache_gated_build;
