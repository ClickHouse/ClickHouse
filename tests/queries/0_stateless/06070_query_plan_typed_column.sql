-- Tags: no-old-analyzer

-- `system.query_log.query_plan` is a typed `Tuple`: the fields of a step are reached as subcolumns, a
-- join and an aggregation are rows of `Joins` and `Aggregations` with the fields of their kind, every
-- other step is a row of `Nodes`. The stages of a step that ran are the elements of its `Stages`; those of
-- a join are its fields `Main`, `Build` and `Probe`, and those of an aggregation `Main`, `Partial` and `Final`.

DROP TABLE IF EXISTS t_left;
DROP TABLE IF EXISTS t_right;
CREATE TABLE t_left (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_right (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_left SELECT number % 100, number FROM numbers(10000);
INSERT INTO t_right SELECT number FROM numbers(50);

SET enable_parallel_replicas = 0, enable_join_runtime_filters = 0;
SET log_query_plans = 1, log_query_plans_time = 1, log_query_plans_join_matches = 1;
SELECT l.k, count() FROM t_left AS l INNER JOIN t_right AS r ON l.k = r.k GROUP BY l.k
SETTINGS join_algorithm = 'hash', log_comment = '06070_join', query_plan_join_swap_table = 0, optimize_aggregation_in_order = 0 FORMAT Null;

-- Written with the table to build first: swapping the inputs makes it the build side all the same.
SELECT count() FROM t_right AS r INNER JOIN t_left AS l ON l.k = r.k
SETTINGS join_algorithm = 'hash', log_comment = '06070_swap', query_plan_join_swap_table = 1, query_plan_optimize_join_order_limit = 10 FORMAT Null;

SELECT count() FROM t_left AS l INNER JOIN t_right AS r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash', grace_hash_join_initial_buckets = 4, log_comment = '06070_grace', query_plan_join_swap_table = 0 FORMAT Null;

SELECT number FROM numbers(100000) ORDER BY number DESC
SETTINGS max_bytes_before_external_sort = 1, max_bytes_ratio_before_external_sort = 0, log_comment = '06070_sort', max_threads = 1 FORMAT Null;

SELECT count() FROM t_left AS l INNER JOIN t_right AS r ON l.k = r.k
SETTINGS join_algorithm = 'full_sorting_merge', log_comment = '06070_full_sorting_merge', query_plan_join_swap_table = 0 FORMAT Null;

SELECT count() FROM t_left AS l INNER JOIN t_right AS r ON l.k = r.k
SETTINGS join_algorithm = 'partial_merge', log_comment = '06070_partial_merge', query_plan_join_swap_table = 0 FORMAT Null;

-- A build side of 50 keys fits an exact set. Not built from the hash table of the join, which would
-- make it a filter of another type.
SELECT count() FROM t_left AS l INNER JOIN t_right AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', log_comment = '06070_runtime_filter', query_plan_join_swap_table = 0,
    enable_join_runtime_filters = 1, join_runtime_filter_from_fixed_hash_table = 0, join_runtime_filter_exact_values_limit = 10000 FORMAT Null;

-- The query of `06070_join`, without collecting the time and the matches.
SELECT l.k, count() FROM t_left AS l INNER JOIN t_right AS r ON l.k = r.k GROUP BY l.k
SETTINGS join_algorithm = 'hash', log_comment = '06070_not_collected', query_plan_join_swap_table = 0, optimize_aggregation_in_order = 0,
    log_query_plans_time = 0, log_query_plans_join_matches = 0 FORMAT Null;
SET log_query_plans = 0;

SYSTEM FLUSH LOGS query_log;

-- Pinned so that a change of the type is a deliberate one: it renames `system.query_log` on the next
-- start, and a field may only be added or widened, never renamed (see `QueryPlanLogColumn`).
SELECT '-- the type';
SELECT type FROM system.columns WHERE database = 'system' AND table = 'query_log' AND name = 'query_plan';

SELECT '-- the plan of a QueryStart row is the default of the type';
SELECT query_plan.Version, length(query_plan.Nodes), length(query_plan.Joins), length(query_plan.Aggregations)
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryStart' AND log_comment = '06070_join';

SELECT '-- the join reports its hash table, its build and probe sides and their stages';
SELECT
    j.HashTable.UniqueKeys > 0,
    j.Build.Rows = 50,
    j.Probe.Rows > 50,
    j.Build.Processors > 0,
    j.Probe.Processors > 0,
    -- The wall clock of a stage is only measured with `log_query_plans_stage_time`.
    j.Probe.WallClockTimeNs IS NULL,
    j.Statistics.Spilled,
    j.Build.Spilled,
    j.Probe.Spilled
FROM system.query_log ARRAY JOIN query_plan.Joins AS j
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06070_join' AND j.NodeType = 'Join';

SELECT '-- the aggregation reports its memory and its two stages, and is not a join';
SELECT
    a.MemoryBytes > 0,
    a.Partial.Processors > 0,
    a.Final.Processors > 0,
    -- `Main` is the stage of a `MergingAggregatedStep`, which an `AggregatingStep` does not have.
    a.Main IS NULL,
    has(query_plan.Joins.NodeId, a.NodeId)
FROM system.query_log ARRAY JOIN query_plan.Aggregations AS a
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06070_join' AND a.NodeType = 'Aggregating';

SELECT '-- a filter over the steps finds the query';
SELECT count()
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06070_join'
    AND arrayExists(j -> j.NodeType = 'Join' AND j.Probe.Processors > 0, query_plan.Joins);

SELECT '-- swapped inputs: the build side is the table the hash table was built from';
SELECT
    j.HashTable.UniqueKeys,
    j.Build.Rows,
    j.Probe.Rows > 50
FROM system.query_log ARRAY JOIN query_plan.Joins AS j
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06070_swap' AND j.NodeType = 'Join';

SELECT '-- a grace hash join that spilled reports the bytes of each side, and their total';
SELECT
    j.Statistics.Spilled = j.Build.Spilled + j.Probe.Spilled,
    j.Build.Spilled > 0,
    j.Probe.Spilled > 0
FROM system.query_log ARRAY JOIN query_plan.Joins AS j
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06070_grace' AND j.NodeType = 'Join';

SELECT '-- a sort that spilled reports the bytes, and its stages';
SELECT
    n.Statistics.Spilled > 0,
    arrayFirst(s -> s.Name = 'Sorting', n.Stages).Processors > 0,
    has(n.Stages.Name, 'Build')
FROM system.query_log ARRAY JOIN query_plan.Nodes AS n
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06070_sort' AND n.NodeType = 'Sorting';

SELECT '-- every step is in one of Nodes, Joins and Aggregations, the one of its kind, and every reference is to a step of the plan';
WITH
    arrayConcat(query_plan.Nodes.NodeId, query_plan.Joins.NodeId, query_plan.Aggregations.NodeId) AS ids,
    arrayFlatten(arrayConcat(query_plan.Nodes.Children, query_plan.Joins.Children, query_plan.Aggregations.Children)) AS children
SELECT
    log_comment,
    length(arrayDistinct(ids)) = length(ids),
    arrayAll(c -> has(ids, c), children),
    has(ids, query_plan.Root),
    arrayAll(t -> t NOT IN ('Join', 'FilledJoin', 'BlockNestedLoopJoin', 'Aggregating', 'AggregatingProjection', 'MergingAggregated'), query_plan.Nodes.NodeType),
    arrayAll(t -> t IN ('Join', 'FilledJoin', 'BlockNestedLoopJoin'), query_plan.Joins.NodeType),
    arrayAll(t -> t IN ('Aggregating', 'AggregatingProjection', 'MergingAggregated'), query_plan.Aggregations.NodeType),
    arrayAll(f -> arrayExists(n -> n.NodeId = f AND n.NodeType = 'BuildRuntimeFilter', query_plan.Nodes), query_plan.RuntimeFilters.NodeId),
    arrayAll(i -> has(ids, i), arrayConcat(query_plan.Indexes.NodeId, query_plan.Projections.NodeId))
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND match(log_comment, '^06070_[a-z_]+$')
ORDER BY log_comment;

SELECT '-- the kind, strictness and algorithm of each join, and the stages it ran';
SELECT log_comment, j.NodeType, j.Kind, j.Strictness, j.Algorithm, arrayFilter((name, processors) -> processors > 0, ['Main', 'Build', 'Probe'], [j.Main.Processors, j.Build.Processors, j.Probe.Processors]) AS stages
FROM system.query_log ARRAY JOIN query_plan.Joins AS j
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND match(log_comment, '^06070_[a-z_]+$')
ORDER BY log_comment;

SELECT '-- a hash join built from the step `Build.Child`, all the rows it output, and probed with its other input';
WITH arrayConcat(
    arrayMap(n -> (n.NodeId, n.Statistics.IO.OutputRows), query_plan.Nodes),
    arrayMap(n -> (n.NodeId, n.Statistics.IO.OutputRows), query_plan.Joins),
    arrayMap(n -> (n.NodeId, n.Statistics.IO.OutputRows), query_plan.Aggregations)) AS outputs
SELECT
    log_comment,
    j.Build.Rows > 0,
    j.Build.Rows = arrayFirst(o -> o.1 = j.Build.Child, outputs).2,
    j.Build.Child != j.Probe.Child,
    arraySort([j.Build.Child, j.Probe.Child]) = arraySort(j.Children)
FROM system.query_log ARRAY JOIN query_plan.Joins AS j
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND match(log_comment, '^06070_[a-z_]+$') AND j.Algorithm = 'HASH'
ORDER BY log_comment;

SELECT '-- the runtime filter is named by the type of filter it built';
SELECT f.Type, f.Reason, f.Replaced, f.UniqueKeys, f.Size > 0, f.Probe.RowsChecked > 0, f.Probe.RowsPassed <= f.Probe.RowsChecked
FROM system.query_log ARRAY JOIN query_plan.RuntimeFilters AS f
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06070_runtime_filter';

-- The matches of the probe side of an inner hash join are derived from what the join outputs, so they
-- are stored without `log_query_plans_join_matches`; those of the build side are not.
SELECT '-- the time and the matches are NULL unless collected';
WITH arrayConcat(query_plan.Nodes.Statistics.Time, query_plan.Joins.Statistics.Time, query_plan.Aggregations.Statistics.Time) AS times
SELECT
    log_comment,
    query_plan.Collected.Time,
    query_plan.Collected.JoinMatches,
    arrayAll(t -> t IS NULL, times),
    j.Build.Matched IS NULL,
    j.Probe.Matched > 0
FROM system.query_log ARRAY JOIN query_plan.Joins AS j
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('06070_join', '06070_not_collected')
ORDER BY log_comment;

SELECT '-- planToString renders the logged plan';
SELECT position(planToString(query_plan), 'Join') > 0, position(planToString(query_plan), 'Stage (probe)') > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06070_join';

DROP TABLE t_left;
DROP TABLE t_right;
