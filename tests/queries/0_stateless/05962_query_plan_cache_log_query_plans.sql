-- Tags: no-parallel, no-random-settings, no-random-merge-tree-settings, no-old-analyzer, no-parallel-replicas
-- A query executed through the query plan cache, both the run that stores the plan and a hit, must
-- record its plan in `system.query_log.query_plan` with `log_query_plans`, like any other query.
-- The plan cache is a single, server-wide cache, so the test runs in isolation (see 04489).

SYSTEM DROP QUERY PLAN CACHE;

DROP TABLE IF EXISTS t_05962;
CREATE TABLE t_05962 (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_05962 SELECT number FROM numbers(100);

SET allow_experimental_query_plan_cache = 1, enable_query_plan_cache = 1, log_query_plans = 1;

SELECT sum(id) FROM t_05962 WHERE id > 10 SETTINGS log_comment = '05962_miss';
SELECT sum(id) FROM t_05962 WHERE id > 10 SETTINGS log_comment = '05962_hit';

SET log_query_plans = 0;
SYSTEM FLUSH LOGS query_log;

SELECT
    log_comment,
    ProfileEvents['QueryPlanCacheHits'] AS hits,
    toJSONString(query_plan) LIKE '%"Nodes"%' AS has_plan,
    toJSONString(query_plan) LIKE '%ReadFromMergeTree%' AS has_read
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('05962_miss', '05962_hit')
ORDER BY event_time_microseconds;

DROP TABLE t_05962;
