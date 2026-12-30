-- Tags: no-flaky-check, no-asan, no-msan, no-tsan, no-ubsan, no-debug, no-parallel
-- no-flaky-check, no-parallel and the sanitizer exclusions: the check below is a wall-clock
-- bound, so it needs runs where machine time relates to real time; the flaky check runs many
-- copies of this test at once, the parallel suite runs it alongside the rest of the suite on
-- one server, and sanitizer builds are an order of magnitude slower.

-- The distributed plan driver must pop every already-finished stage at once: stages finish
-- together at the end of the query, and a driver that takes one stage per poll interval turns
-- this ~40-stage plan into at least 4 seconds of idle waiting (100 ms per stage) regardless of
-- hardware, so the bound below cannot pass on such a driver.

SET make_distributed_plan = 1, distributed_plan_execute_locally = 1, enable_parallel_replicas = 0, max_rows_to_group_by = 0;

CREATE TABLE tt (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO tt SELECT number FROM numbers(100);

SET opentelemetry_start_trace_probability = 1;
SELECT sum(c) FROM (SELECT count() AS c FROM tt WHERE k % 20 = 1 GROUP BY k % 3 UNION ALL SELECT count() AS c FROM tt WHERE k % 20 = 2 GROUP BY k % 3 UNION ALL SELECT count() AS c FROM tt WHERE k % 20 = 3 GROUP BY k % 3 UNION ALL SELECT count() AS c FROM tt WHERE k % 20 = 4 GROUP BY k % 3 UNION ALL SELECT count() AS c FROM tt WHERE k % 20 = 5 GROUP BY k % 3 UNION ALL SELECT count() AS c FROM tt WHERE k % 20 = 6 GROUP BY k % 3 UNION ALL SELECT count() AS c FROM tt WHERE k % 20 = 7 GROUP BY k % 3 UNION ALL SELECT count() AS c FROM tt WHERE k % 20 = 8 GROUP BY k % 3 UNION ALL SELECT count() AS c FROM tt WHERE k % 20 = 9 GROUP BY k % 3 UNION ALL SELECT count() AS c FROM tt WHERE k % 20 = 10 GROUP BY k % 3 UNION ALL SELECT count() AS c FROM tt WHERE k % 20 = 11 GROUP BY k % 3 UNION ALL SELECT count() AS c FROM tt WHERE k % 20 = 12 GROUP BY k % 3 UNION ALL SELECT count() AS c FROM tt WHERE k % 20 = 13 GROUP BY k % 3 UNION ALL SELECT count() AS c FROM tt WHERE k % 20 = 14 GROUP BY k % 3 UNION ALL SELECT count() AS c FROM tt WHERE k % 20 = 15 GROUP BY k % 3 UNION ALL SELECT count() AS c FROM tt WHERE k % 20 = 16 GROUP BY k % 3 UNION ALL SELECT count() AS c FROM tt WHERE k % 20 = 17 GROUP BY k % 3 UNION ALL SELECT count() AS c FROM tt WHERE k % 20 = 18 GROUP BY k % 3 UNION ALL SELECT count() AS c FROM tt WHERE k % 20 = 19 GROUP BY k % 3 UNION ALL SELECT count() AS c FROM tt WHERE k % 20 = 20 GROUP BY k % 3)
SETTINGS log_comment = '05047_finished_stages_drain', distributed_plan_fallback_to_local_execution = 0;
SET opentelemetry_start_trace_probability = 0;

SYSTEM FLUSH LOGS query_log, opentelemetry_span_log;

-- The unfixed driver waits 100 ms for each of about 40 stages, so about 4 seconds after the last stage has finished. The
-- time before that depends on the speed of the server and is not limited.
SELECT
    countIf(operation_name = 'DistributedPlanStage::execute') > 0,
    maxIf(finish_time_us, operation_name = 'DistributedPlanExecutor::execute')
        - maxIf(finish_time_us, operation_name = 'DistributedPlanStage::execute') BETWEEN 0 AND 3000000
FROM system.opentelemetry_span_log
WHERE finish_date >= yesterday() AND trace_id IN
(
    SELECT trace_id FROM system.opentelemetry_span_log
    WHERE finish_date >= yesterday() AND operation_name = 'query' AND attribute['clickhouse.query_id'] IN
    (
        SELECT query_id FROM system.query_log
        WHERE type = 'QueryFinish' AND is_initial_query AND current_database = currentDatabase()
            AND log_comment = '05047_finished_stages_drain' AND event_date >= yesterday()
    )
)
SETTINGS make_distributed_plan = 0;
