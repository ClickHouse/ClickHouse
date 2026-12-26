-- With `enable_join_seal_gated_reading` the left table of a hash join is read only after the runtime filter of
-- the right table is ready. Such a read reports its progress while it runs, so a limit on the rows to read
-- applies to it: with `read_overflow_mode = 'break'` the read stops early and the join gets a part of the table.

SET enable_analyzer = 1;
SET enable_join_runtime_filters = 1, enable_join_seal_gated_reading = 1;
SET join_runtime_filter_min_probe_rows = 0, enable_join_runtime_filters_index_analysis = 0;
SET enable_parallel_replicas = 0, query_plan_join_shard_by_pk_ranges = 0;
SET query_plan_join_swap_table = 'false', query_plan_optimize_join_order_randomize = 0, join_algorithm = 'hash';
-- One stream and small blocks: the limit is reached after a few blocks, long before the end of the table.
SET max_threads = 1, max_block_size = 1024;

CREATE TABLE t_probe (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 128, auto_statistics_types = '';
INSERT INTO t_probe SELECT number FROM numbers(100000);

-- 100 keys, each in its own granule of the left table: the join has to read 12800 rows of it.
CREATE TABLE t_build (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
INSERT INTO t_build SELECT number * 1000 FROM numbers(100);

SELECT count() > 0 FROM (EXPLAIN PIPELINE SELECT count() FROM t_probe AS p JOIN t_build AS b ON p.k = b.k)
WHERE explain LIKE '%SealGatedRead%';

SELECT count() < 100 FROM t_probe AS p JOIN t_build AS b ON p.k = b.k
SETTINGS max_rows_to_read = 2000, read_overflow_mode = 'break';
