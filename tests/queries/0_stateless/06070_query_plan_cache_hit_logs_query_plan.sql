-- A query plan cache hit logs its plan to `system.query_log` like a miss.
SET enable_query_plan_cache = 1;
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS qpc_log;
CREATE TABLE qpc_log (a UInt64) ENGINE = MergeTree ORDER BY a;
INSERT INTO qpc_log VALUES (1);

SET log_query_plans = 1;
SELECT a FROM qpc_log SETTINGS log_comment = 'qpc_log_miss';
SELECT a FROM qpc_log SETTINGS log_comment = 'qpc_log_hit';
SET log_query_plans = 0;

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, empty(query_plan), ProfileEvents['QueryPlanCacheHits']
FROM system.query_log
WHERE type = 'QueryFinish'
  AND current_database = currentDatabase()
  AND log_comment IN ('qpc_log_miss', 'qpc_log_hit')
ORDER BY event_time_microseconds;

DROP TABLE qpc_log;
