-- Tags: no-old-analyzer

-- A recursive CTE evaluates its steps by building a whole new InterpreterSelectQueryAnalyzer per
-- iteration, from RecursiveCTESource::generate -- that is, while the outer query is already
-- running. If such an interpreter can reach the query's `QueryPlanLogCapture`, it captures over
-- the plan this row is about, and `query_plan` ends up describing the recursive arm instead. The
-- capture is therefore handed only to the interpreter executeQuery built, and nested ones never
-- see it.
--
-- The check is that the stored plan aggregates: the outer query selects `sum(n)`, every recursive
-- step selects `n`.

SET log_query_plans = 1;
WITH RECURSIVE counter AS
(
    SELECT 1 AS n
    UNION ALL
    SELECT n + 1 FROM counter WHERE n < 5
)
SELECT sum(n) FROM counter SETTINGS log_comment = '05182_recursive_cte' FORMAT Null;
SET log_query_plans = 0;

SYSTEM FLUSH LOGS query_log;

SELECT
    'recursive_cte',
    count(),
    -- A plan was stored at all.
    anyLast(query_plan.Version IS NOT NULL AND notEmpty(query_plan.Nodes[])),
    -- The stored plan is the one of the outer query, which aggregates, not that of the recursive step.
    anyLast(arrayExists(n -> n.NodeType::String = 'Aggregating', query_plan.Aggregations[])),
    -- And the root it names really is a step of the same plan.
    anyLast(has(
        arrayMap(n -> n.NodeId::UInt64, arrayConcat(query_plan.Nodes[], query_plan.Joins[], query_plan.Aggregations[])),
        query_plan.Root::UInt64))
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05182_recursive_cte';
