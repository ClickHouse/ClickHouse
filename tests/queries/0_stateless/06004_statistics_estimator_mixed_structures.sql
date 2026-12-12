-- The parts of a table can have statistics of different structures, e.g. after `auto_statistics_types` changed, or
-- after `ADD STATISTICS` without `MATERIALIZE STATISTICS`. The selectivity estimator used to keep only the parts with
-- the structure of the first part it saw and extrapolate their selectivity to all rows, so that a predicate could be
-- estimated at all rows of the table while it matches a few of them, or the other way round. Now the estimates of the
-- parts of each structure add up, whichever structure comes first.
--
-- The estimate is the row count the join reorder derives for the table under the predicate, as in
-- 05079_statistics_unknown_atom_order_independence. Statistics-based part pruning is disabled, so that the parts of
-- both structures reach the estimator, and the predicates keep the parts of both structures anyway.

SET materialize_statistics_on_insert = 1; -- pinned: the statistics of each part are built on insert
SET explain_query_plan_default = 'pretty'; -- the `legacy` format prints no `Join:` line without `actions = 1`

DROP TABLE IF EXISTS t_mixed_stats_uniq_first;
DROP TABLE IF EXISTS t_mixed_stats_basic_first;
DROP TABLE IF EXISTS t_mixed_stats_dim;
DROP TABLE IF EXISTS t_mixed_stats_estimates;

-- Partition 0 gets `basic, uniq_v2` statistics, partition 1 only `basic`.
CREATE TABLE t_mixed_stats_uniq_first (p UInt8, f UInt64, k UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY tuple()
SETTINGS auto_statistics_types = 'basic, uniq_v2';
INSERT INTO t_mixed_stats_uniq_first SELECT 0, number + 1, number FROM numbers(100);
ALTER TABLE t_mixed_stats_uniq_first MODIFY SETTING auto_statistics_types = 'basic';
INSERT INTO t_mixed_stats_uniq_first SELECT 1, number + 101, number % 10000 FROM numbers(100000);

-- The same rows, with the two statistics sets swapped.
CREATE TABLE t_mixed_stats_basic_first (p UInt8, f UInt64, k UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY tuple()
SETTINGS auto_statistics_types = 'basic';
INSERT INTO t_mixed_stats_basic_first SELECT 0, number + 1, number FROM numbers(100);
ALTER TABLE t_mixed_stats_basic_first MODIFY SETTING auto_statistics_types = 'basic, uniq_v2';
INSERT INTO t_mixed_stats_basic_first SELECT 1, number + 101, number % 10000 FROM numbers(100000);

CREATE TABLE t_mixed_stats_dim (k UInt64) ENGINE = MergeTree ORDER BY tuple()
SETTINGS auto_statistics_types = 'basic, uniq_v2';
INSERT INTO t_mixed_stats_dim SELECT number FROM numbers(10000);

SELECT table, partition, statistics FROM system.parts_columns
WHERE database = currentDatabase() AND table IN ('t_mixed_stats_uniq_first', 't_mixed_stats_basic_first') AND active AND column = 'f'
GROUP BY ALL
ORDER BY table, partition;

CREATE TABLE t_mixed_stats_estimates (table_name String, predicate String, estimated_rows Nullable(UInt64)) ENGINE = Memory;

-- `..._randomize` substitutes random cardinalities and `use_hash_table_stats_for_join_reordering` can override them with
-- row counts measured by earlier executions, so both are disabled.

INSERT INTO t_mixed_stats_estimates
SELECT 't_mixed_stats_uniq_first', 'f < 101', toUInt64OrNull(extract(explain, 't_mixed_stats_uniq_first\\[(\\d+)\\]'))
FROM (EXPLAIN PLAN keep_logical_steps = 1
      SELECT count() FROM t_mixed_stats_uniq_first INNER JOIN t_mixed_stats_dim ON t_mixed_stats_dim.k = t_mixed_stats_uniq_first.k
      WHERE t_mixed_stats_uniq_first.f < 101
      SETTINGS use_statistics = 1, use_statistics_for_part_pruning = 0, min_marks_per_part_to_load_statistics = 0,
               enable_cascades_optimizer = 0, enable_parallel_replicas = 0, query_plan_optimize_join_order_limit = 10,
               query_plan_optimize_join_order_randomize = 0, use_hash_table_stats_for_join_reordering = 0)
WHERE explain LIKE '%Join:%' LIMIT 1;

INSERT INTO t_mixed_stats_estimates
SELECT 't_mixed_stats_uniq_first', 'f > 99', toUInt64OrNull(extract(explain, 't_mixed_stats_uniq_first\\[(\\d+)\\]'))
FROM (EXPLAIN PLAN keep_logical_steps = 1
      SELECT count() FROM t_mixed_stats_uniq_first INNER JOIN t_mixed_stats_dim ON t_mixed_stats_dim.k = t_mixed_stats_uniq_first.k
      WHERE t_mixed_stats_uniq_first.f > 99
      SETTINGS use_statistics = 1, use_statistics_for_part_pruning = 0, min_marks_per_part_to_load_statistics = 0,
               enable_cascades_optimizer = 0, enable_parallel_replicas = 0, query_plan_optimize_join_order_limit = 10,
               query_plan_optimize_join_order_randomize = 0, use_hash_table_stats_for_join_reordering = 0)
WHERE explain LIKE '%Join:%' LIMIT 1;

INSERT INTO t_mixed_stats_estimates
SELECT 't_mixed_stats_basic_first', 'f < 101', toUInt64OrNull(extract(explain, 't_mixed_stats_basic_first\\[(\\d+)\\]'))
FROM (EXPLAIN PLAN keep_logical_steps = 1
      SELECT count() FROM t_mixed_stats_basic_first INNER JOIN t_mixed_stats_dim ON t_mixed_stats_dim.k = t_mixed_stats_basic_first.k
      WHERE t_mixed_stats_basic_first.f < 101
      SETTINGS use_statistics = 1, use_statistics_for_part_pruning = 0, min_marks_per_part_to_load_statistics = 0,
               enable_cascades_optimizer = 0, enable_parallel_replicas = 0, query_plan_optimize_join_order_limit = 10,
               query_plan_optimize_join_order_randomize = 0, use_hash_table_stats_for_join_reordering = 0)
WHERE explain LIKE '%Join:%' LIMIT 1;

INSERT INTO t_mixed_stats_estimates
SELECT 't_mixed_stats_basic_first', 'f > 99', toUInt64OrNull(extract(explain, 't_mixed_stats_basic_first\\[(\\d+)\\]'))
FROM (EXPLAIN PLAN keep_logical_steps = 1
      SELECT count() FROM t_mixed_stats_basic_first INNER JOIN t_mixed_stats_dim ON t_mixed_stats_dim.k = t_mixed_stats_basic_first.k
      WHERE t_mixed_stats_basic_first.f > 99
      SETTINGS use_statistics = 1, use_statistics_for_part_pruning = 0, min_marks_per_part_to_load_statistics = 0,
               enable_cascades_optimizer = 0, enable_parallel_replicas = 0, query_plan_optimize_join_order_limit = 10,
               query_plan_optimize_join_order_randomize = 0, use_hash_table_stats_for_join_reordering = 0)
WHERE explain LIKE '%Join:%' LIMIT 1;

SELECT 'every estimate was extracted', count() = 4 AND countIf(estimated_rows IS NOT NULL) = 4
FROM t_mixed_stats_estimates;

-- Within 1% of the true row count, which is the same for both tables.
SELECT table_name, predicate, true_rows, abs(toInt64(estimated_rows) - toInt64(true_rows)) <= intDiv(true_rows, 100) + 1 AS estimate_is_close
FROM t_mixed_stats_estimates
INNER JOIN
(
    SELECT 'f < 101' AS predicate, countIf(f < 101) AS true_rows FROM t_mixed_stats_uniq_first
    UNION ALL
    SELECT 'f > 99' AS predicate, countIf(f > 99) AS true_rows FROM t_mixed_stats_uniq_first
) AS truth USING (predicate)
ORDER BY table_name, predicate;

DROP TABLE t_mixed_stats_estimates;
DROP TABLE t_mixed_stats_dim;
DROP TABLE t_mixed_stats_basic_first;
DROP TABLE t_mixed_stats_uniq_first;
