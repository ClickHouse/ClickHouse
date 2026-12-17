-- `log_query_plans_stage_time` controls the time of the stages in `system.query_log.query_plan`: without it,
-- and without `log_processors_profiles`, which times the processors too, `WallClockTimeNs` and the time of
-- each processor, `ProcessorTimeNs`, are absent from the document, while the stages and their number of
-- processors are still there.

SET log_queries = 1, log_query_plans = 1, log_query_plans_probability = 1;

SELECT sum(number) FROM numbers(100000) SETTINGS log_query_plans_stage_time = 1, log_comment = '06186_with' FORMAT Null;
SELECT sum(number) FROM numbers(100000) SETTINGS log_query_plans_stage_time = 0, log_processors_profiles = 0, log_comment = '06186_without' FORMAT Null;

SYSTEM FLUSH LOGS query_log;

SELECT
    log_comment,
    arrayExists(n -> arrayExists(s -> s.WallClockTimeNs::UInt64 > 0, n.Stages[]), query_plan.Nodes[]) AS wall_clock_time,
    arrayExists(n -> arrayExists(s -> s.ProcessorTimeNs.Sum::UInt64 > 0, n.Stages[]), query_plan.Nodes[]) AS processor_time,
    arrayExists(n -> arrayExists(s -> s.Processors::UInt64 > 0, n.Stages[]), query_plan.Nodes[]) AS processors,
    arrayExists(n -> arrayExists(s -> s.WallClockTimeNs IS NOT NULL OR s.ProcessorTimeNs.Sum IS NOT NULL, n.Stages[]), query_plan.Nodes[]) AS time_present
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('06186_with', '06186_without')
ORDER BY log_comment;
