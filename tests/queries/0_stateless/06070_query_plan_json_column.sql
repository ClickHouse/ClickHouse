-- Tags: no-old-analyzer

-- `system.query_log.query_plan` is a `JSON` document: the fields of a step are reached as paths, a
-- join and an aggregation are elements of `Joins` and `Aggregations` with the fields of their kind, every
-- other step is an element of `Nodes`. The stages of a step that ran are the elements of its `Stages`; those
-- of a join are its fields `Main`, `Build` and `Probe`, and those of an aggregation `Main`, `Partial` and
-- `Final`. A value a step does not have, because it does not apply or was not collected, is absent.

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

SELECT '-- the type';
SELECT type FROM system.columns WHERE database = 'system' AND table = 'query_log' AND name = 'query_plan';

-- Pinned so that a change of the layout is a deliberate one: a reader finds a field by its path, so a
-- field may only be added, never renamed or given another type, without a new `Version`. Only the
-- paths every run of the queries above writes are here; a field that is absent depending on the run
-- would make the list unstable.
SELECT '-- the layout: the root';
SELECT DISTINCT p.1, p.2
FROM system.query_log ARRAY JOIN JSONAllPathsWithTypes(query_plan) AS p
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND match(log_comment, '^06070_[a-z_]+$')
ORDER BY 1, 2;

SELECT '-- the layout: Nodes';
SELECT DISTINCT p.1, p.2
FROM system.query_log ARRAY JOIN query_plan.Nodes[] AS n ARRAY JOIN JSONAllPathsWithTypes(n) AS p
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND match(log_comment, '^06070_[a-z_]+$')
ORDER BY 1, 2;

SELECT '-- the layout: Nodes[].Stages';
SELECT DISTINCT p.1, p.2
FROM system.query_log ARRAY JOIN query_plan.Nodes[] AS n ARRAY JOIN n.Stages[] AS s ARRAY JOIN JSONAllPathsWithTypes(s) AS p
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND match(log_comment, '^06070_[a-z_]+$')
ORDER BY 1, 2;

SELECT '-- the layout: Joins';
SELECT DISTINCT p.1, p.2
FROM system.query_log ARRAY JOIN query_plan.Joins[] AS j ARRAY JOIN JSONAllPathsWithTypes(j) AS p
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND match(log_comment, '^06070_[a-z_]+$')
ORDER BY 1, 2;

SELECT '-- the layout: Aggregations';
SELECT DISTINCT p.1, p.2
FROM system.query_log ARRAY JOIN query_plan.Aggregations[] AS a ARRAY JOIN JSONAllPathsWithTypes(a) AS p
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND match(log_comment, '^06070_[a-z_]+$')
ORDER BY 1, 2;

SELECT '-- the layout: Indexes';
SELECT DISTINCT p.1, p.2
FROM system.query_log ARRAY JOIN query_plan.Indexes[] AS i ARRAY JOIN JSONAllPathsWithTypes(i) AS p
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND match(log_comment, '^06070_[a-z_]+$')
ORDER BY 1, 2;

SELECT '-- the layout: RuntimeFilters';
SELECT DISTINCT p.1, p.2
FROM system.query_log ARRAY JOIN query_plan.RuntimeFilters[] AS f ARRAY JOIN JSONAllPathsWithTypes(f) AS p
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND match(log_comment, '^06070_[a-z_]+$')
ORDER BY 1, 2;

SELECT '-- the plan of a QueryStart row is the empty document';
SELECT toString(query_plan), query_plan.Version IS NULL, length(query_plan.Nodes[]), length(query_plan.Joins[]), length(query_plan.Aggregations[])
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryStart' AND log_comment = '06070_join';

SELECT '-- the join reports its hash table, its build and probe sides and their stages';
SELECT
    j.HashTable.UniqueKeys::UInt64 > 0,
    j.Build.Rows::UInt64 = 50,
    j.Probe.Rows::UInt64 > 50,
    j.Build.Processors::UInt64 > 0,
    j.Probe.Processors::UInt64 > 0,
    -- The wall clock of a stage is only measured with `log_query_plans_stage_time`.
    j.Probe.WallClockTimeNs IS NULL,
    j.Statistics.Spilled,
    j.Build.Spilled,
    j.Probe.Spilled
FROM system.query_log ARRAY JOIN query_plan.Joins[] AS j
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06070_join' AND j.NodeType = 'Join';

SELECT '-- the aggregation reports its memory and its two stages, and is not a join';
SELECT
    a.MemoryBytes::UInt64 > 0,
    a.Partial.Processors::UInt64 > 0,
    a.Final.Processors::UInt64 > 0,
    -- `Main` is the stage of a `MergingAggregatedStep`, which an `AggregatingStep` does not have.
    empty(JSONAllPaths(a.^Main)),
    has(query_plan.Joins[].NodeId::Array(UInt64), a.NodeId::UInt64)
FROM system.query_log ARRAY JOIN query_plan.Aggregations[] AS a
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06070_join' AND a.NodeType = 'Aggregating';

SELECT '-- a filter over the steps finds the query';
SELECT count()
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06070_join'
    AND arrayExists(j -> j.NodeType = 'Join' AND j.Probe.Processors::UInt64 > 0, query_plan.Joins[]);

SELECT '-- swapped inputs: the build side is the table the hash table was built from';
SELECT
    j.HashTable.UniqueKeys,
    j.Build.Rows,
    j.Probe.Rows::UInt64 > 50
FROM system.query_log ARRAY JOIN query_plan.Joins[] AS j
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06070_swap' AND j.NodeType = 'Join';

SELECT '-- a grace hash join that spilled reports the bytes of each side, and their total';
SELECT
    j.Statistics.Spilled::UInt64 = j.Build.Spilled::UInt64 + j.Probe.Spilled::UInt64,
    j.Build.Spilled::UInt64 > 0,
    j.Probe.Spilled::UInt64 > 0
FROM system.query_log ARRAY JOIN query_plan.Joins[] AS j
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06070_grace' AND j.NodeType = 'Join';

SELECT '-- a sort that spilled reports the bytes, and its stages';
SELECT
    n.Statistics.Spilled::UInt64 > 0,
    arrayFirst(s -> s.Name = 'Sorting', n.Stages[]).Processors::UInt64 > 0,
    has(n.Stages[].Name::Array(String), 'Build')
FROM system.query_log ARRAY JOIN query_plan.Nodes[] AS n
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06070_sort' AND n.NodeType = 'Sorting';

SELECT '-- every step is in one of Nodes, Joins and Aggregations, the one of its kind, and every reference is to a step of the plan';
WITH
    arrayConcat(query_plan.Nodes[], query_plan.Joins[], query_plan.Aggregations[]) AS steps,
    arrayMap(n -> n.NodeId::UInt64, steps) AS ids,
    arrayFlatten(arrayMap(n -> n.Children::Array(UInt64), steps)) AS children
SELECT
    log_comment,
    length(arrayDistinct(ids)) = length(ids),
    arrayAll(c -> has(ids, c), children),
    has(ids, query_plan.Root::UInt64),
    arrayAll(t -> t NOT IN ('Join', 'FilledJoin', 'BlockNestedLoopJoin', 'Aggregating', 'AggregatingProjection', 'MergingAggregated'), query_plan.Nodes[].NodeType::Array(String)),
    arrayAll(t -> t IN ('Join', 'FilledJoin', 'BlockNestedLoopJoin'), query_plan.Joins[].NodeType::Array(String)),
    arrayAll(t -> t IN ('Aggregating', 'AggregatingProjection', 'MergingAggregated'), query_plan.Aggregations[].NodeType::Array(String)),
    arrayAll(f -> arrayExists(n -> n.NodeId::UInt64 = f AND n.NodeType = 'BuildRuntimeFilter', query_plan.Nodes[]), query_plan.RuntimeFilters[].NodeId::Array(UInt64)),
    arrayAll(i -> has(ids, i), arrayConcat(query_plan.Indexes[].NodeId::Array(UInt64), query_plan.Projections[].NodeId::Array(UInt64)))
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND match(log_comment, '^06070_[a-z_]+$')
ORDER BY log_comment;

SELECT '-- the kind, strictness and algorithm of each join, and the stages it ran';
SELECT log_comment, j.NodeType, j.Kind, j.Strictness, j.Algorithm, arrayFilter((name, processors) -> processors > 0, ['Main', 'Build', 'Probe'], [j.Main.Processors::UInt64, j.Build.Processors::UInt64, j.Probe.Processors::UInt64]) AS stages
FROM system.query_log ARRAY JOIN query_plan.Joins[] AS j
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND match(log_comment, '^06070_[a-z_]+$')
ORDER BY log_comment;

SELECT '-- a hash join built from the step `Build.Child`, all the rows it output, and probed with its other input';
WITH arrayMap(n -> (n.NodeId::UInt64, n.Statistics.IO.OutputRows::UInt64), arrayConcat(query_plan.Nodes[], query_plan.Joins[], query_plan.Aggregations[])) AS outputs
SELECT
    log_comment,
    j.Build.Rows::UInt64 > 0,
    j.Build.Rows::UInt64 = arrayFirst(o -> o.1 = j.Build.Child::UInt64, outputs).2,
    j.Build.Child::UInt64 != j.Probe.Child::UInt64,
    arraySort([j.Build.Child::UInt64, j.Probe.Child::UInt64]) = arraySort(j.Children::Array(UInt64))
FROM system.query_log ARRAY JOIN query_plan.Joins[] AS j
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND match(log_comment, '^06070_[a-z_]+$') AND j.Algorithm = 'HASH'
ORDER BY log_comment;

SELECT '-- the runtime filter is named by the type of filter it built';
SELECT f.Type, f.Reason, f.Replaced, f.UniqueKeys, f.Size::UInt64 > 0, f.Probe.RowsChecked::UInt64 > 0, f.Probe.RowsPassed::UInt64 <= f.Probe.RowsChecked::UInt64
FROM system.query_log ARRAY JOIN query_plan.RuntimeFilters[] AS f
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06070_runtime_filter';

-- The matches of the probe side of an inner hash join are derived from what the join outputs, so they
-- are stored without `log_query_plans_join_matches`; those of the build side are not.
SELECT '-- the time and the matches are absent unless collected';
WITH arrayConcat(query_plan.Nodes[], query_plan.Joins[], query_plan.Aggregations[]) AS steps
SELECT
    log_comment,
    query_plan.Collected.Time,
    query_plan.Collected.JoinMatches,
    arrayAll(n -> empty(JSONAllPaths(n.^Statistics.Time)), steps),
    j.Build.Matched IS NULL,
    j.Probe.Matched::UInt64 > 0
FROM system.query_log ARRAY JOIN query_plan.Joins[] AS j
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('06070_join', '06070_not_collected')
ORDER BY log_comment;

SELECT '-- planToString renders the logged plan';
SELECT position(planToString(query_plan), 'Join') > 0, position(planToString(query_plan), 'Stage (probe)') > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06070_join';

DROP TABLE t_left;
DROP TABLE t_right;
