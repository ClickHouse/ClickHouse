-- Tags: no-fasttest
-- no-fasttest: the queries are dispatched to the clusters of tests/config/config.d/distributed_query.xml.

SET allow_introspection_functions = 1;
SET make_distributed_plan = 1, distributed_plan_execute_locally = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, max_rows_to_group_by = 0;

DROP TABLE IF EXISTS t_flame_graph_traces;
CREATE TABLE t_flame_graph_traces (k UInt8, trace Array(String)) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_flame_graph_traces VALUES (1, ['main', 'a']), (1, ['main', 'a']), (2, ['main', 'b']);

-- The state of `flameGraph` cannot be serialized, so these queries run locally.
SELECT arrayJoin(flameGraph(trace)) FROM (SELECT CAST([18446744073709551600, 18446744073709551601] AS Array(UInt64)) AS trace);
SELECT arrayJoin(flameGraph(trace)) AS line FROM t_flame_graph_traces ORDER BY line;
SELECT arrayJoin(flameGraph(trace)) AS line FROM t_flame_graph_traces ORDER BY line SETTINGS enable_cascades_optimizer = 1;
SELECT k, flameGraph(trace) FROM t_flame_graph_traces GROUP BY k ORDER BY k;

-- Without the fallback, the plan is refused before any task runs.
SELECT flameGraph(trace) FROM t_flame_graph_traces SETTINGS distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }
SELECT flameGraph(trace) FROM t_flame_graph_traces SETTINGS distributed_plan_fallback_to_local_execution = 0, enable_cascades_optimizer = 1; -- { serverError SUPPORT_IS_DISABLED }
-- Combinators answer for the function they wrap.
SELECT flameGraphIf(trace, k = 1) FROM t_flame_graph_traces SETTINGS distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }
SELECT flameGraphMerge(s) FROM (SELECT flameGraphState(trace) AS s FROM t_flame_graph_traces) SETTINGS distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }
SELECT flameGraphArgMax(trace, k) FROM t_flame_graph_traces SETTINGS distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }
SELECT flameGraphMap(map('x', trace)) FROM t_flame_graph_traces SETTINGS distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }
SELECT flameGraphTuple(tuple(trace)) FROM t_flame_graph_traces SETTINGS distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }

-- A column that holds such a state cannot be shipped either: a `-State` result through `-Distinct`, or a window function.
SELECT k, finalizeAggregation(s) FROM (SELECT k, flameGraphStateDistinct(trace) AS s FROM t_flame_graph_traces GROUP BY k) ORDER BY k;
SELECT finalizeAggregation(flameGraphState(trace) OVER (PARTITION BY k ORDER BY trace)) AS s FROM t_flame_graph_traces ORDER BY s;
SELECT k, finalizeAggregation(s) FROM (SELECT k, flameGraphStateDistinct(trace) AS s FROM t_flame_graph_traces GROUP BY k) ORDER BY k SETTINGS distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }
SELECT finalizeAggregation(flameGraphState(trace) OVER (PARTITION BY k)) FROM t_flame_graph_traces SETTINGS distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }

-- Nor a constant of an expression: the task carries its value.
SELECT finalizeAggregation(materialize((SELECT flameGraphState(['a']) SETTINGS make_distributed_plan = 0))) FROM numbers(2);
SELECT finalizeAggregation(materialize((SELECT flameGraphState(['a']) SETTINGS make_distributed_plan = 0))) FROM numbers(2) SETTINGS distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }
SELECT count() FROM t_flame_graph_traces WHERE k > length(finalizeAggregation(materialize((SELECT flameGraphState(['a']) SETTINGS make_distributed_plan = 0)))) SETTINGS distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }
SELECT count() FROM t_flame_graph_traces PREWHERE k > length(finalizeAggregation(materialize((SELECT flameGraphState(['a']) SETTINGS make_distributed_plan = 0)))) SETTINGS distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }
SELECT count() FROM t_flame_graph_traces AS a JOIN t_flame_graph_traces AS b ON a.k = b.k AND length(finalizeAggregation(materialize((SELECT flameGraphState(['a']) SETTINGS make_distributed_plan = 0)))) > 0 SETTINGS distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }
SELECT k, x FROM (SELECT k, 1 AS x FROM t_flame_graph_traces) ORDER BY k WITH FILL INTERPOLATE (x AS x + length(finalizeAggregation(materialize((SELECT flameGraphState(['a']) SETTINGS make_distributed_plan = 0))))) SETTINGS distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }

-- Nor a state held in the state of another function.
SELECT finalizeAggregation(tupleElement(finalizeAggregation(materialize((SELECT anyState(tuple(initializeAggregation('flameGraphState', [toString(number)]), number::Dynamic)) FROM numbers(1) SETTINGS make_distributed_plan = 0))), 1)) FROM numbers(2);
SELECT finalizeAggregation(tupleElement(finalizeAggregation(materialize((SELECT anyState(tuple(initializeAggregation('flameGraphState', [toString(number)]), number::Dynamic)) FROM numbers(1) SETTINGS make_distributed_plan = 0))), 1)) FROM numbers(2) SETTINGS distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }

-- The same plans with a serializable state are distributed.
SELECT arrayJoin(flameGraphDistinct(trace)) AS line FROM t_flame_graph_traces ORDER BY line SETTINGS distributed_plan_fallback_to_local_execution = 0;
SELECT length(groupArray(trace)) FROM t_flame_graph_traces SETTINGS distributed_plan_fallback_to_local_execution = 0;
SELECT length(groupArray(trace)) FROM (SELECT [1, 2]::Array(UInt64) AS trace) SETTINGS distributed_plan_fallback_to_local_execution = 0;
SELECT finalizeAggregation(materialize((SELECT sumState(1) SETTINGS make_distributed_plan = 0))) FROM numbers(2) SETTINGS distributed_plan_fallback_to_local_execution = 0;
SELECT finalizeAggregation(finalizeAggregation(materialize((SELECT anyState(initializeAggregation('sumState', number)) FROM numbers(1) SETTINGS make_distributed_plan = 0)))) FROM numbers(2) SETTINGS distributed_plan_fallback_to_local_execution = 0;

DROP TABLE t_flame_graph_traces;
