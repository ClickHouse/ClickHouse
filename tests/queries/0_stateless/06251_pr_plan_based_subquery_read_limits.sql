-- Random settings limits: max_insert_threads=(1, 1)

-- An `IN` subquery that is not read with parallel replicas itself is shipped to the replicas inside the plan of the
-- fragment, and every replica builds the set from it. The read of the subquery must keep the size limits of its own
-- `SETTINGS` there, as when the replica plans the query itself.

DROP TABLE IF EXISTS t_subquery_limits SYNC;
DROP TABLE IF EXISTS t_subquery_limits_set SYNC;

CREATE TABLE t_subquery_limits (id UInt64, v UInt8) ENGINE = MergeTree ORDER BY v;
INSERT INTO t_subquery_limits VALUES (1, 0), (50000, 0);

-- One part, so the first block of a read has the smallest or the largest ids, not 50000.
CREATE TABLE t_subquery_limits_set (id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 8192;
INSERT INTO t_subquery_limits_set SELECT number + 2 FROM numbers(100000);

SET automatic_parallel_replicas_mode = 0;
SET enable_parallel_replicas = 1, max_parallel_replicas = 3,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1,
    parallel_replicas_plan_based = 1,
    -- Only remote replicas run the fragment, so the reads of the set are deserialized ones.
    parallel_replicas_local_plan = 0;

-- `enable_parallel_replicas = 0` in a subquery keeps its read out of parallel replicas, so its set is shipped as a plan.
SELECT id FROM t_subquery_limits WHERE id NOT IN (SELECT id FROM t_subquery_limits_set SETTINGS enable_parallel_replicas = 0) ORDER BY id;

-- The subquery's own overflow mode wins over the one of the query.
SELECT countIf(match(explain, '^ *ReadFromParallelReplicas')) FROM (EXPLAIN distributed = 1
SELECT id FROM t_subquery_limits WHERE id NOT IN (SELECT id FROM t_subquery_limits_set SETTINGS enable_parallel_replicas = 0, read_overflow_mode_leaf = 'throw') ORDER BY id
SETTINGS max_rows_to_read_leaf = 2, read_overflow_mode_leaf = 'break') SETTINGS explain_query_plan_default = 'legacy';

SELECT id FROM t_subquery_limits WHERE id NOT IN (SELECT id FROM t_subquery_limits_set SETTINGS enable_parallel_replicas = 0, read_overflow_mode_leaf = 'throw') ORDER BY id
SETTINGS max_rows_to_read_leaf = 2, read_overflow_mode_leaf = 'break'; -- { serverError TOO_MANY_ROWS }

-- The subquery's own limit.
SELECT id FROM t_subquery_limits WHERE id NOT IN (SELECT id FROM t_subquery_limits_set SETTINGS enable_parallel_replicas = 0, max_rows_to_read_leaf = 2) ORDER BY id; -- { serverError TOO_MANY_ROWS }

SELECT id FROM t_subquery_limits WHERE id NOT IN (SELECT id FROM t_subquery_limits_set SETTINGS enable_parallel_replicas = 0, max_rows_to_read = 10) ORDER BY id; -- { serverError TOO_MANY_ROWS }

-- The same for a set from `numbers`.
SELECT id FROM t_subquery_limits WHERE id NOT IN (SELECT number + 2 FROM numbers(100000) SETTINGS enable_parallel_replicas = 0, read_overflow_mode_leaf = 'throw') ORDER BY id
SETTINGS max_rows_to_read_leaf = 2, read_overflow_mode_leaf = 'break'; -- { serverError TOO_MANY_ROWS }

SELECT id FROM t_subquery_limits WHERE id NOT IN (SELECT number + 2 FROM numbers(100000) SETTINGS enable_parallel_replicas = 0, max_bytes_to_read_leaf = 1000) ORDER BY id; -- { serverError TOO_MANY_BYTES }

-- A subquery without its own limits has those of the query: the set is cut after its first block.
SELECT count() FROM t_subquery_limits WHERE id NOT IN (SELECT id FROM t_subquery_limits_set SETTINGS enable_parallel_replicas = 0)
SETTINGS max_rows_to_read_leaf = 2, read_overflow_mode_leaf = 'break', max_block_size = 8192, max_threads = 1;

-- An outer limit still applies when the subquery lifts its own: the replica counts every row it reads.
SELECT id FROM t_subquery_limits WHERE id NOT IN (SELECT id FROM t_subquery_limits_set SETTINGS enable_parallel_replicas = 0, max_rows_to_read_leaf = 0) ORDER BY id
SETTINGS max_rows_to_read_leaf = 2; -- { serverError TOO_MANY_ROWS }

-- The outer limits are on a `FROM` subquery, so the fragment is sent with that subquery's settings.
SELECT countIf(match(explain, '^ *ReadFromParallelReplicas')) FROM (EXPLAIN distributed = 1
SELECT id FROM (SELECT id FROM t_subquery_limits WHERE id NOT IN (SELECT id FROM t_subquery_limits_set SETTINGS enable_parallel_replicas = 0, read_overflow_mode_leaf = 'throw')
SETTINGS max_rows_to_read_leaf = 2, read_overflow_mode_leaf = 'break') ORDER BY id) SETTINGS explain_query_plan_default = 'legacy';

SELECT id FROM (SELECT id FROM t_subquery_limits WHERE id NOT IN (SELECT id FROM t_subquery_limits_set SETTINGS enable_parallel_replicas = 0, read_overflow_mode_leaf = 'throw')
SETTINGS max_rows_to_read_leaf = 2, read_overflow_mode_leaf = 'break') ORDER BY id; -- { serverError TOO_MANY_ROWS }

SELECT id FROM (SELECT id FROM t_subquery_limits WHERE id NOT IN (SELECT id FROM t_subquery_limits_set SETTINGS enable_parallel_replicas = 0, max_rows_to_read_leaf = 0, read_overflow_mode_leaf = 'throw')
SETTINGS max_rows_to_read_leaf = 2, read_overflow_mode_leaf = 'break', max_block_size = 8192, max_threads = 1) ORDER BY id;

DROP TABLE t_subquery_limits SYNC;
DROP TABLE t_subquery_limits_set SYNC;
