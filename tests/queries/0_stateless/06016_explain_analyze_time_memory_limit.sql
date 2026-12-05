-- Tags: no-parallel-replicas, no-old-analyzer
-- no-parallel-replicas: EXPLAIN ANALYZE rejects distributed plans (NOT_IMPLEMENTED).
-- no-old-analyzer: the plan is captured for `system.query_log` only with `allow_experimental_analyzer`.

-- The work intervals that `EXPLAIN ANALYZE time = 1` and `log_query_plans_time` record must not fail
-- the query they measure. Every executor thread records one interval per task. The query below runs
-- many small tasks with almost no memory of its own, and its intervals take about twice its memory
-- limit (18 MiB without the limit). They are dropped instead, and the query succeeds without them.

-- 1. `EXPLAIN ANALYZE time = 1` says that the intervals were dropped, and its steps have no
--    `Time` and `Concurrency` groups.
SELECT
    countIf(explain LIKE '  Execution:   work intervals dropped at the memory limit%'),
    countIf(explain LIKE '%Time: step%'),
    countIf(explain LIKE '%Concurrency: step%')
FROM (EXPLAIN ANALYZE time = 1 SELECT sum(number) FROM numbers_mt(10000000))
SETTINGS max_block_size = 64, max_threads = 2, max_memory_usage = '10M';

-- 2. A logged plan tells that the intervals were not collected.
SELECT sum(number) FROM numbers_mt(10000000)
SETTINGS log_query_plans = 1, log_query_plans_time = 1, log_comment = '06016_dropped',
    max_block_size = 64, max_threads = 2, max_memory_usage = '10M';

SYSTEM FLUSH LOGS query_log;

SELECT
    JSONExtractBool(plan, 'Collected', 'Time'),
    arrayExists(n -> JSONHas(n, 'Statistics', 'Time'), JSONExtractArrayRaw(plan, 'Nodes')),
    arrayExists(n -> JSONHas(n, 'Statistics', 'Concurrency'), JSONExtractArrayRaw(plan, 'Nodes')),
    JSONHas(plan, 'ExecutionTimeBreakdown')
FROM
(
    SELECT toJSONString(query_plan) AS plan
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06016_dropped'
);
