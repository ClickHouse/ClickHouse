-- Plan-based parallel replicas ship a join together with its right side, so a `WITH TOTALS` there is computed on the
-- replicas. The initiator must keep the totals they send, also without a local replica (`parallel_replicas_local_plan = 0`).
-- https://github.com/ClickHouse/ClickHouse/issues/120000

DROP TABLE IF EXISTS t_06045;
CREATE TABLE t_06045 (item_id UInt64) ENGINE = MergeTree ORDER BY item_id;
INSERT INTO t_06045 VALUES (1), (1);

SET enable_parallel_replicas = 1, parallel_replicas_plan_based = 1, automatic_parallel_replicas_mode = 0,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1;

SELECT * FROM (SELECT item_id FROM t_06045) AS l
LEFT JOIN (SELECT item_id FROM t_06045 GROUP BY item_id WITH TOTALS ORDER BY item_id) AS r ON l.item_id = r.item_id
SETTINGS parallel_replicas_local_plan = 0;

SELECT '-----';

SELECT * FROM (SELECT item_id FROM t_06045) AS l
LEFT JOIN (SELECT item_id FROM t_06045 GROUP BY item_id WITH TOTALS ORDER BY item_id) AS r ON l.item_id = r.item_id
SETTINGS parallel_replicas_local_plan = 1;

-- A `WITH TOTALS` consumed by an aggregation in the shipped part produces no totals, so the totals of the outer join,
-- from its right side, are kept.
DROP TABLE IF EXISTS t_06045_m;
CREATE TABLE t_06045_m (item_id UInt64) ENGINE = Memory;
INSERT INTO t_06045_m VALUES (1), (1), (2);
INSERT INTO t_06045 VALUES (2);

SELECT '-----';

SELECT * FROM
(
    SELECT l.item_id, r.n FROM t_06045 AS l
    LEFT JOIN (SELECT count() AS n FROM (SELECT item_id FROM t_06045 GROUP BY item_id WITH TOTALS)) AS r ON l.item_id = r.n
) AS a
LEFT JOIN (SELECT item_id, count() AS cnt FROM t_06045_m GROUP BY item_id WITH TOTALS) AS b USING (item_id)
ORDER BY ALL
SETTINGS parallel_replicas_local_plan = 0, query_plan_join_swap_table = 'false';

SELECT '-----';

SELECT * FROM
(
    SELECT l.item_id, r.n FROM t_06045 AS l
    LEFT JOIN (SELECT count() AS n FROM (SELECT item_id FROM t_06045 GROUP BY item_id WITH TOTALS)) AS r ON l.item_id = r.n
) AS a
LEFT JOIN (SELECT item_id, count() AS cnt FROM t_06045_m GROUP BY item_id WITH TOTALS) AS b USING (item_id)
ORDER BY ALL
SETTINGS parallel_replicas_local_plan = 1, query_plan_join_swap_table = 'false';

SELECT '-----';

-- Without a local plan the totals of the result come from the replicas (`RemoteTotals`). With it, the local branch
-- runs the same fragment and computes them (`TotalsHavingTransform`), and the totals the replicas send are not used.
SELECT * FROM (SELECT item_id FROM t_06045) AS l
LEFT JOIN (SELECT item_id FROM t_06045 GROUP BY item_id WITH TOTALS ORDER BY item_id) AS r ON l.item_id = r.item_id
FORMAT Null SETTINGS parallel_replicas_local_plan = 0, log_processors_profiles = 1, log_comment = '06045_totals_without_local_plan';
SELECT * FROM (SELECT item_id FROM t_06045) AS l
LEFT JOIN (SELECT item_id FROM t_06045 GROUP BY item_id WITH TOTALS ORDER BY item_id) AS r ON l.item_id = r.item_id
FORMAT Null SETTINGS parallel_replicas_local_plan = 1, log_processors_profiles = 1, log_comment = '06045_totals_with_local_plan';

SYSTEM FLUSH LOGS query_log, processors_profile_log;

SELECT q.log_comment, countIf(p.name = 'RemoteTotals') > 0 AS totals_from_replicas,
    countIf(p.name = 'TotalsHavingTransform') > 0 AS totals_from_local_branch
FROM system.query_log AS q LEFT JOIN system.processors_profile_log AS p ON p.query_id = q.query_id
WHERE q.current_database = currentDatabase() AND q.event_date >= yesterday() AND q.event_time >= now() - INTERVAL 10 MINUTE AND q.type = 'QueryFinish' AND q.is_initial_query
    AND startsWith(q.log_comment, '06045_totals_')
    AND p.event_date >= yesterday() AND p.event_time >= now() - INTERVAL 10 MINUTE
GROUP BY q.log_comment
ORDER BY q.log_comment
SETTINGS enable_parallel_replicas = 0;

DROP TABLE t_06045_m;
DROP TABLE t_06045;
