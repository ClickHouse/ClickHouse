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

DROP TABLE t_06045;
