-- Tags: no-old-analyzer

-- Verifies that the statistics stored in `system.query_log.query_plan` are the numbers the query
-- actually produced, not merely that the plan has some. `05045` checks the shape; this checks
-- the values.
--
-- The query is deliberately the shallowest plan that still reads rows -- one Expression over one
-- source -- so the source step is at a fixed path and the row count is exact. `log_comment`
-- identifies the row, leaving the query itself free of markers that would add steps to its plan.

SET log_query_plans = 1, log_query_plans_stage_time = 1;
SELECT number FROM numbers(12345) SETTINGS log_comment = '05047_stats' FORMAT Null;
SET log_query_plans = 0;

SYSTEM FLUSH LOGS query_log;

SELECT
    'io',
    count(),
    -- The source produced exactly the rows asked of it, and the root passed them through. The
    -- nodes are addressed by type rather than by position: a flat array has no guaranteed order,
    -- and that is also the shape the column exists for -- every step reachable without knowing
    -- how deep it sits.
    anyLast(source.Statistics.IO.OutputRows::UInt64),
    anyLast(root.Statistics.IO.InputRows::UInt64),
    anyLast(root.Statistics.IO.OutputRows::UInt64),
    -- 12345 UInt64 values.
    anyLast(source.Statistics.IO.OutputBytes::UInt64),
    -- Two steps, and the root names the one below it.
    anyLast(length(nodes)),
    anyLast(root.Children::Array(UInt64)) = [anyLast(source.NodeId::UInt64)]
FROM
(
    SELECT
        query_plan.Nodes[] AS nodes,
        arrayFilter(n -> n.NodeType = 'ReadFromSystemNumbers', nodes)[1] AS source,
        arrayFilter(n -> n.NodeId = query_plan.Root, nodes)[1] AS root
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05047_stats'
);

-- The timings are not deterministic, so assert the invariants that must hold of any measurement
-- rather than the values: a step that ran took a positive amount of wall clock, it cannot have
-- taken more than the query did, and the per-processor distribution has to be ordered.
--
-- The assertions are over the quantities a share of query time or a degree of parallelism is
-- computed from: the query-level totals at the root and the per-stage primaries.
SELECT
    'timings',
    anyLast(stage.WallClockTimeNs::UInt64) > 0,
    anyLast(stage.Processors::UInt64) > 0,
    anyLast(stage.ProcessorTimeNs.Min::UInt64) <= anyLast(stage.ProcessorTimeNs.Max::UInt64),
    anyLast(stage.ProcessorTimeNs.Sum::UInt64) > 0,
    -- The query-level figures every stage is read against. A step cannot have been busy for
    -- longer than the query executed, which is what keeps a derived share at or below 100%.
    anyLast(execution_time_ns) > 0,
    anyLast(stage.WallClockTimeNs::UInt64) <= anyLast(execution_time_ns),
    anyLast(max_threads) > 0
FROM
(
    SELECT
        query_plan.ExecutionTimeNs::UInt64 AS execution_time_ns,
        query_plan.MaxThreads::UInt64 AS max_threads,
        arrayFilter(n -> n.NodeType = 'ReadFromSystemNumbers', query_plan.Nodes[])[1] AS source,
        arrayFirst(s -> s.Name = 'Main', source.Stages[]) AS stage
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05047_stats'
);
