-- Tags: no-old-analyzer

-- What projection analysis decided is captured in `Projections`, keyed by the `ReadFromMergeTree` step,
-- the same data `EXPLAIN projections = 1` renders.
--
-- The projection has to cover the table only in part for there to be anything to report: when it
-- covers the query whole, the read of the table is replaced by a read of the projection and the
-- choice shows up as the step's name instead. So the projection is added between two inserts, which
-- leaves the first part without it.

DROP TABLE IF EXISTS t_05326;

CREATE TABLE t_05326 (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a;

INSERT INTO t_05326 SELECT number, number % 10 FROM numbers(50000);
ALTER TABLE t_05326 ADD PROJECTION p_by_b (SELECT b, count() GROUP BY b);
INSERT INTO t_05326 SELECT number, number % 10 FROM numbers(50000, 50000);

SET log_query_plans = 1;

-- Set explicitly rather than relied on: there is nothing for projection analysis to report with
-- projections off, and the randomized settings do turn them off.
SELECT b, count() FROM t_05326 WHERE '05326_projection' != '' GROUP BY b ORDER BY b
SETTINGS optimize_use_projections = 1 FORMAT Null;

SET log_query_plans = 0;
SYSTEM FLUSH LOGS query_log;

-- The projection points at the step that read the table, and its counters report what was read
-- through it: the part that has the projection.
SELECT
    'projections',
    anyLast(arrayFirst(n -> n.NodeId::UInt64 = projection.NodeId::UInt64, nodes).NodeType::String),
    anyLast(projection.Name::String),
    anyLast(projection.SelectedParts::UInt64) > 0,
    anyLast(projection.SelectedMarks::UInt64) > 0,
    anyLast(projection.SelectedRows::UInt64) > 0
FROM
(
    SELECT query_plan.Nodes[] AS nodes, projection
    FROM system.query_log
    ARRAY JOIN query_plan.Projections[] AS projection
    WHERE current_database = currentDatabase() AND type = 'QueryFinish'
      AND position(query, '05326_projection') > 0
);

DROP TABLE t_05326;
