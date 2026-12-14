-- `log_query_plans_stage_time` controls the wall-clock time of the stages in `system.query_log.query_plan`:
-- without it `WallClockTimeNs` is 0, and the time of each processor, `ProcessorTimeNs`, is still measured.

SET log_queries = 1, log_query_plans = 1, log_query_plans_probability = 1;

SELECT sum(number) FROM numbers(100000) SETTINGS log_query_plans_stage_time = 1, log_comment = '06186_with' FORMAT Null;
SELECT sum(number) FROM numbers(100000) SETTINGS log_query_plans_stage_time = 0, log_comment = '06186_without' FORMAT Null;

SYSTEM FLUSH LOGS query_log;

SELECT
    log_comment,
    arrayExists(n -> arrayExists(s -> s.WallClockTimeNs > 0, n.Stages), query_plan.Nodes) AS wall_clock_time,
    arrayExists(n -> arrayExists(s -> s.ProcessorTimeNs.Sum > 0, n.Stages), query_plan.Nodes) AS processor_time
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('06186_with', '06186_without')
ORDER BY log_comment;
