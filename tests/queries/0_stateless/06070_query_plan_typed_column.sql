-- Tags: no-old-analyzer

-- `system.query_log.query_plan` is a typed `Tuple`: the fields of a step are reached as subcolumns,
-- the statistics of a kind of step are zeros on a step of another kind, and the stages of a step
-- are named fields of its kind.

DROP TABLE IF EXISTS t_left;
DROP TABLE IF EXISTS t_right;
CREATE TABLE t_left (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_right (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_left SELECT number % 100, number FROM numbers(10000);
INSERT INTO t_right SELECT number FROM numbers(50);

SET enable_parallel_replicas = 0;
SET log_query_plans = 1;
SELECT l.k, count() FROM t_left AS l INNER JOIN t_right AS r ON l.k = r.k GROUP BY l.k
SETTINGS join_algorithm = 'hash', log_comment = '06070_join', query_plan_join_swap_table = 0, optimize_aggregation_in_order = 0 FORMAT Null;

-- Written with the table to build first: swapping the inputs makes it the build side all the same.
SELECT count() FROM t_right AS r INNER JOIN t_left AS l ON l.k = r.k
SETTINGS join_algorithm = 'hash', log_comment = '06070_swap', query_plan_join_swap_table = 1, query_plan_optimize_join_order_limit = 10 FORMAT Null;

SELECT count() FROM t_left AS l INNER JOIN t_right AS r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash', grace_hash_join_initial_buckets = 4, log_comment = '06070_grace', query_plan_join_swap_table = 0 FORMAT Null;

SELECT number FROM numbers(100000) ORDER BY number DESC
SETTINGS max_bytes_before_external_sort = 1, max_bytes_ratio_before_external_sort = 0, log_comment = '06070_sort', max_threads = 1 FORMAT Null;
SET log_query_plans = 0;

SYSTEM FLUSH LOGS query_log;

-- Pinned so that a change of the type is a deliberate one: it renames `system.query_log` on the next
-- start, and a field may only be added or widened, never renamed (see `QueryPlanLogColumn`).
SELECT '-- the type';
SELECT type FROM system.columns WHERE database = 'system' AND table = 'query_log' AND name = 'query_plan';

SELECT '-- the plan of a QueryStart row is the default of the type';
SELECT query_plan.Version, length(query_plan.Nodes)
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryStart' AND log_comment = '06070_join';

SELECT '-- the join reports its hash table, its build and probe sides and their stages';
SELECT
    n.Statistics.Join.HashTable.UniqueKeys > 0,
    n.Statistics.Join.Build.Rows = 50,
    n.Statistics.Join.Probe.Rows > 50,
    n.Statistics.Join.Build.Processors > 0,
    n.Statistics.Join.Probe.Processors > 0,
    n.Statistics.Join.Probe.WallClockTimeNs <= query_plan.ExecutionTimeNs,
    n.Statistics.Aggregate.MemoryBytes,
    n.Statistics.Spilled,
    n.Statistics.Join.Build.Spilled,
    n.Statistics.Join.Probe.Spilled
FROM system.query_log ARRAY JOIN query_plan.Nodes AS n
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06070_join' AND n.NodeType = 'Join';

SELECT '-- the aggregation reports its memory and its two stages, and nothing of a join';
SELECT
    n.Statistics.Aggregate.MemoryBytes > 0,
    n.Statistics.Aggregate.PartialAggregation.Processors > 0,
    n.Statistics.Aggregate.FinalAggregation.Processors > 0,
    n.Statistics.Join.HashTable.UniqueKeys,
    n.Statistics.Join.Build.Processors,
    n.Statistics.Join.Probe.RowsEstimated,
    n.Statistics.Join.Cost.Estimated
FROM system.query_log ARRAY JOIN query_plan.Nodes AS n
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06070_join' AND n.NodeType = 'Aggregating';

SELECT '-- a filter over the steps finds the query';
SELECT count()
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06070_join'
    AND arrayExists(n -> n.NodeType = 'Join' AND n.Statistics.Join.Probe.Processors > 0, query_plan.Nodes);

SELECT '-- swapped inputs: the build side is the table the hash table was built from';
SELECT
    n.Statistics.Join.HashTable.UniqueKeys,
    n.Statistics.Join.Build.Rows,
    n.Statistics.Join.Probe.Rows > 50
FROM system.query_log ARRAY JOIN query_plan.Nodes AS n
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06070_swap' AND n.NodeType = 'Join';

SELECT '-- a grace hash join that spilled reports the bytes of each side, and their total';
SELECT
    n.Statistics.Spilled = n.Statistics.Join.Build.Spilled + n.Statistics.Join.Probe.Spilled,
    n.Statistics.Join.Build.Spilled > 0,
    n.Statistics.Join.Probe.Spilled > 0
FROM system.query_log ARRAY JOIN query_plan.Nodes AS n
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06070_grace' AND n.NodeType = 'Join';

SELECT '-- a sort that spilled reports the bytes, and its stages';
SELECT
    n.Statistics.Spilled > 0,
    n.Statistics.Sort.Sorting.Processors > 0,
    n.Statistics.Join.Build.Processors
FROM system.query_log ARRAY JOIN query_plan.Nodes AS n
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06070_sort' AND n.NodeType = 'Sorting';

SELECT '-- planToASCII renders the logged plan';
SELECT position(planToASCII(query_plan), 'Join') > 0, position(planToASCII(query_plan), 'Stage (probe)') > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06070_join';

DROP TABLE t_left;
DROP TABLE t_right;
