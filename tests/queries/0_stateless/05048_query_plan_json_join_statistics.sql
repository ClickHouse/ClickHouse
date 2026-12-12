-- Tags: no-old-analyzer

-- A join reports metrics of its own -- how many rows each side saw, how large the hash table grew --
-- only when the query runs with the join analyze mode on, which `log_query_plans` turns on. The
-- plan stored for a query with a join therefore fills `Join.Build`, `Join.Probe` and `Join.HashTable`
-- alongside its I/O and its timings.
--
-- The mode has to be set before the interpreter is built, because every join reads it while the
-- planner constructs it; a join built without it does not even allocate the counters. That makes
-- this easy to break silently, and the assertions below are what would catch it.

DROP TABLE IF EXISTS j_left;
DROP TABLE IF EXISTS j_right;

CREATE TABLE j_left (k UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE j_right (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO j_left SELECT number FROM numbers(20000);
INSERT INTO j_right SELECT number * 2 FROM numbers(5000);

SET log_query_plans = 1;
-- The plan is captured on the initiator only, and with parallel replicas its share of the join can be empty.
SELECT count() FROM j_left JOIN j_right USING (k)
SETTINGS log_comment = '05048_hash', join_algorithm = 'hash', enable_parallel_replicas = 0 FORMAT Null;
SET log_query_plans = 0;

-- The same query without plan logging must not pay for the counters.
SELECT count() FROM j_left JOIN j_right USING (k)
SETTINGS log_comment = '05048_off', join_algorithm = 'hash', enable_parallel_replicas = 0 FORMAT Null;

SYSTEM FLUSH LOGS query_log;

SELECT
    'join_stats',
    count(),
    -- Counts are asserted as invariants rather than as values. Which table ends up on the build
    -- side is the optimiser's choice, and the test harness randomises settings that influence it,
    -- so pinning `Build.Rows` to the size of one table passes or fails depending on the draw.
    -- Without the analyze mode, the join's own statistics would all be zero.
    anyLast(n.Statistics.Join.Build.Rows) > 0,
    anyLast(n.Statistics.Join.HashTable.UniqueKeys) > 0,
    anyLast(n.Statistics.Join.HashTable.Memory) > 0,
    -- How many rows the probe side sees is not pinned: a runtime filter built from the build side
    -- prunes the left scan first, so the count depends on an optimisation, not on the join. What
    -- must hold is that the join cannot match more rows than it probed.
    anyLast(n.Statistics.Join.Probe.Matched) <= anyLast(n.Statistics.Join.Probe.Rows),
    anyLast(n.Statistics.Join.Probe.Rows) > 0,
    -- A hash join splits into two stages, which are also only told apart in analyze mode.
    anyLast(n.Statistics.Join.Build.Processors) > 0,
    anyLast(n.Statistics.Join.Probe.Processors) > 0
FROM system.query_log ARRAY JOIN query_plan.Nodes AS n
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05048_hash' AND n.NodeType = 'Join';

-- Nothing is captured at all with the setting off, so no counters were collected either.
SELECT 'off', count(), anyLast(query_plan.Version)
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05048_off';

DROP TABLE j_left;
DROP TABLE j_right;
