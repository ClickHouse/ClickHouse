-- Tags: no-parallel-replicas, no-old-analyzer
-- no-parallel-replicas: EXPLAIN ANALYZE rejects distributed plans (NOT_IMPLEMENTED).
-- no-old-analyzer: the plan is captured for `system.query_log` only with `allow_experimental_analyzer`.

-- The work intervals that `EXPLAIN ANALYZE time = 1` and `log_query_plans_time` record must not fail
-- the query they measure. Every executor thread records one interval per task, and their memory is the
-- query's. When the query is about to exceed its memory limit, the intervals are dropped, and the query
-- succeeds without them.

-- 1. A query with many small tasks and almost no memory of its own: its intervals alone take about twice
--    its memory limit (18 MiB without the limit). `EXPLAIN ANALYZE time = 1` says that the intervals were
--    dropped, and its steps have no `Time` and `Concurrency` groups.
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

-- 3. A query that fits its memory limit on its own, close to it: the peak is about 128 MiB of 150 MiB. Its
--    intervals would take about 48 MiB more. The allocation that goes over the limit is then usually one of
--    the query's own, the 64 MiB of `groupArray`, so the intervals are given back before it can fail.
SELECT
    countIf(explain LIKE '  Execution:   work intervals dropped at the memory limit%')
FROM (EXPLAIN ANALYZE time = 0 SELECT length(groupArray(number)) FROM numbers(6000000))
SETTINGS max_block_size = 16, max_threads = 1, max_memory_usage = 157286400;

SELECT
    countIf(explain LIKE '  Execution:   work intervals dropped at the memory limit%'),
    countIf(explain LIKE '%Time: step%'),
    countIf(explain LIKE '%Concurrency: step%')
FROM (EXPLAIN ANALYZE time = 1 SELECT length(groupArray(number)) FROM numbers(6000000))
SETTINGS max_block_size = 16, max_threads = 1, max_memory_usage = 157286400;

SELECT length(groupArray(number)) FROM numbers(6000000)
SETTINGS log_query_plans = 1, log_query_plans_time = 1, log_comment = '06016_near_limit',
    max_block_size = 16, max_threads = 1, max_memory_usage = 157286400;

SYSTEM FLUSH LOGS query_log;

SELECT
    log_comment,
    JSONLength(plan, 'Nodes') > 0,
    JSONExtractBool(plan, 'Collected', 'Time'),
    arrayExists(n -> JSONHas(n, 'Statistics', 'Time'), JSONExtractArrayRaw(plan, 'Nodes')),
    arrayExists(n -> JSONHas(n, 'Statistics', 'Concurrency'), JSONExtractArrayRaw(plan, 'Nodes')),
    JSONHas(plan, 'ExecutionTimeBreakdown')
FROM
(
    SELECT log_comment, toJSONString(query_plan) AS plan
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('06016_dropped', '06016_near_limit')
)
ORDER BY log_comment;
