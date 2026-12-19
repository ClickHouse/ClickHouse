-- Tags: no-old-analyzer

-- Verifies `system.query_log.query_plan`: which queries get a plan, which do not, and that the
-- stored value is the plan that actually ran, with its runtime statistics.
--
-- Rows are matched on `log_comment` and on `currentDatabase()`, so the assertions cannot see
-- themselves, an earlier run, or another test running in parallel.
--
-- The column is a `JSON` document and the plan is stored flat: `Version`, `Root`, `ExecutionTimeNs`,
-- `MaxThreads` and arrays of steps (`Nodes`, `Joins`, `Aggregations`), with each step naming its
-- children by `NodeId`. A field a step lacks is absent from the document.

SET log_query_plans = 0;
SELECT count() FROM numbers(1000) WHERE number > 900 SETTINGS log_comment = '05045_off' FORMAT Null;

SET log_query_plans = 1, log_query_plans_stage_time = 1;

-- A plain SELECT is captured. A million rows keeps the per-step timings above the resolution of
-- the clock, so the statistics assertions are not racing the noise floor.
SELECT number FROM numbers(1000000) WHERE number % 7 = 0 ORDER BY number DESC LIMIT 3 SETTINGS log_comment = '05045_finish' FORMAT Null;

-- A query failing during execution keeps the plan it was running, but has no statistics: they are
-- collected when the pipeline is finalized, which a failing query never reaches.
SELECT throwIf(number = 5, '05045_throw') FROM numbers(10) SETTINGS log_comment = '05045_throw'; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

SET log_query_plans = 0;
SYSTEM FLUSH LOGS query_log;

-- Nothing is stored while the setting is off: the column holds the empty document.
SELECT 'off', count(), anyLast(toString(query_plan))
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish'
  AND log_comment = '05045_off';

-- The QueryStart row of a captured query carries no plan: none exists yet at that point.
SELECT 'query_start', count(), anyLast(toString(query_plan))
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryStart'
  AND log_comment = '05045_finish';

-- A plan was logged, describes the tree that ran, and carries statistics.
SELECT
    'finish',
    count(),
    anyLast(query_plan.Version IS NOT NULL),
    anyLast(query_plan.Version::UInt64),
    -- The root it names is one of its steps.
    anyLast(has(arrayConcat(query_plan.Nodes[].NodeId, query_plan.Joins[].NodeId, query_plan.Aggregations[].NodeId), query_plan.Root)),
    anyLast(notEmpty(query_plan.Nodes[])),
    anyLast(arrayExists(n -> n.Statistics.IO.OutputRows::UInt64 > 0, query_plan.Nodes[])),
    anyLast(arrayExists(n -> n.NodeType = 'ReadFromSystemNumbers', query_plan.Nodes[])),
    anyLast(arrayExists(n -> arrayExists(s -> s.Name = 'Main' AND s.WallClockTimeNs::UInt64 > 0, n.Stages[]), query_plan.Nodes[])),
    anyLast(arrayExists(n -> n.NodeType = 'Filter', query_plan.Nodes[])),
    anyLast(arrayExists(n -> n.NodeType = 'Sorting', query_plan.Nodes[]))
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish'
  AND log_comment = '05045_finish';

-- A failed query keeps its plan and reports no statistics at all.
SELECT
    'exception',
    count(),
    anyLast(query_plan.Version IS NOT NULL),
    anyLast(has(arrayConcat(query_plan.Nodes[].NodeId, query_plan.Joins[].NodeId, query_plan.Aggregations[].NodeId), query_plan.Root)),
    -- No step has `Statistics`, and no stage reports processors that ran.
    anyLast(arrayExists(n -> notEmpty(JSONAllPaths(n.^Statistics)) OR arrayExists(s -> s.Processors::UInt64 > 0, n.Stages[]), query_plan.Nodes[]))
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'ExceptionWhileProcessing'
  AND log_comment = '05045_throw';
