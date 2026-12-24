-- Tags: no-parallel, no-random-settings, no-random-merge-tree-settings, no-old-analyzer, no-parallel-replicas
-- A plan executed through the query plan cache reads its tables directly, without the planner, so it
-- must reproduce the read shape the planner chooses: a single stream with small blocks for a small
-- `LIMIT`, and `max_threads` times `max_streams_to_max_threads_ratio` streams otherwise.
-- The plan cache is a single, server-wide cache, so the test runs in isolation (see 04489).

SYSTEM DROP QUERY PLAN CACHE;

DROP TABLE IF EXISTS t_read_shape;
CREATE TABLE t_read_shape (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_read_shape SELECT number FROM numbers(1000000);

SET max_threads = 4, log_processors_profiles = 1;

SELECT k FROM t_read_shape LIMIT 3 FORMAT Null SETTINGS log_comment = '06065_limit_off';
SELECT max(k % 7) FROM t_read_shape FORMAT Null SETTINGS max_streams_to_max_threads_ratio = 2, log_comment = '06065_ratio_off';

SET allow_experimental_query_plan_cache = 1, enable_query_plan_cache = 1;

SELECT k FROM t_read_shape LIMIT 3 FORMAT Null SETTINGS log_comment = '06065_limit_miss';
SELECT k FROM t_read_shape LIMIT 3 FORMAT Null SETTINGS log_comment = '06065_limit_hit';
SELECT max(k % 7) FROM t_read_shape FORMAT Null SETTINGS max_streams_to_max_threads_ratio = 2, log_comment = '06065_ratio_miss';
SELECT max(k % 7) FROM t_read_shape FORMAT Null SETTINGS max_streams_to_max_threads_ratio = 2, log_comment = '06065_ratio_hit';

SYSTEM FLUSH LOGS query_log, processors_profile_log;

-- Each read of the single part is split into exactly as many streams as requested.
SELECT q.log_comment, q.hits, p.read_streams, q.rows
FROM
(
    SELECT query_id, log_comment, event_time_microseconds, ProfileEvents['QueryPlanCacheHits'] AS hits, read_rows AS rows
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '06065\\_%' AND log_comment NOT LIKE '%.sql%'
) AS q
LEFT JOIN
(
    SELECT query_id, countIf(name LIKE 'MergeTreeSelect%') AS read_streams
    FROM system.processors_profile_log
    WHERE event_date >= yesterday()
    GROUP BY query_id
) AS p USING (query_id)
ORDER BY q.event_time_microseconds;

DROP TABLE t_read_shape;
