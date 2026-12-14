-- Tags: no-old-analyzer

-- `log_query_plans_time` and `log_query_plans_join_matches` turn on the collection that the `time`
-- and `matches` settings of `EXPLAIN ANALYZE` turn on, and the plan records under `Collected` which
-- of them the query ran with.

DROP TABLE IF EXISTS p_left;
DROP TABLE IF EXISTS p_right;

CREATE TABLE p_left (k UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE p_right (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO p_left SELECT number FROM numbers(20000);
INSERT INTO p_right SELECT number * 2 FROM numbers(5000);

SET log_query_plans = 1;

-- The right side of an `ALL INNER` hash join reports how many of its rows matched only with the
-- extra bookkeeping, because nothing the join produces anyway carries that number.
-- The plan is captured on the initiator only, and with parallel replicas its share of the join can be empty.
SELECT count() FROM p_left ALL INNER JOIN p_right USING (k)
SETTINGS log_comment = '05315_default', join_algorithm = 'hash', enable_parallel_replicas = 0 FORMAT Null;

-- Each setting alone turns on only its own collection.
SELECT count() FROM p_left ALL INNER JOIN p_right USING (k)
SETTINGS log_comment = '05315_time', join_algorithm = 'hash', log_query_plans_time = 1, enable_parallel_replicas = 0 FORMAT Null;

SELECT count() FROM p_left ALL INNER JOIN p_right USING (k)
SETTINGS log_comment = '05315_matches', join_algorithm = 'hash', log_query_plans_join_matches = 1, enable_parallel_replicas = 0 FORMAT Null;

SELECT count() FROM p_left ALL INNER JOIN p_right USING (k)
SETTINGS log_comment = '05315_both', join_algorithm = 'hash', log_query_plans_time = 1, log_query_plans_join_matches = 1, enable_parallel_replicas = 0 FORMAT Null;

SET log_query_plans = 0;

-- Without `log_query_plans` the two settings capture nothing on their own.
SELECT count() FROM p_left ALL INNER JOIN p_right USING (k)
SETTINGS log_comment = '05315_off', join_algorithm = 'hash', log_query_plans_time = 1, log_query_plans_join_matches = 1 FORMAT Null;

SYSTEM FLUSH LOGS query_log;

SELECT
    log_comment,
    toUInt8(plan.Collected.Time),
    toUInt8(plan.Collected.JoinMatches),
    -- Whether any step measured a `Time` and a `Concurrency`, which come from the work intervals.
    arrayExists(s -> s.Time.StepTimeNs > 0, statistics),
    arrayExists(s -> s.Concurrency.Branch.Denominator > 0, statistics),
    -- The query-level split of the execution time comes from the work intervals too.
    plan.ExecutionTimeBreakdown.InStepsNs + plan.ExecutionTimeBreakdown.IdleNs > 0,
    plan.ExecutionTimeBreakdown.InStepsNs > 0,
    -- Which table ends up on the build side is the optimiser's choice, so the count is not pinned.
    join_step.Build.Matched > 0
FROM
(
    SELECT
        log_comment,
        query_plan AS plan,
        -- The statistics of every step: joins and aggregations are stored apart from the other steps.
        arrayFlatten(arrayConcat(plan.Nodes.Statistics, plan.Joins.Statistics, plan.Aggregations.Statistics)) AS statistics,
        arrayFilter(n -> n.NodeType = 'Join', plan.Joins)[1] AS join_step
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('05315_default', '05315_time', '05315_matches', '05315_both')
)
ORDER BY log_comment;

SELECT 'off', count(), anyLast(query_plan.Version)
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05315_off';

DROP TABLE p_left;
DROP TABLE p_right;
