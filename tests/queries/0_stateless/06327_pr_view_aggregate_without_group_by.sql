-- A view with an aggregate function but without GROUP BY returns one row, so it is not eligible for
-- parallel_replicas_allow_view_over_mergetree: the outer query over it must not be sent to the replicas.

DROP VIEW IF EXISTS v_pr_agg;
DROP TABLE IF EXISTS t_pr_agg;

CREATE TABLE t_pr_agg (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 1;
INSERT INTO t_pr_agg SELECT number FROM numbers(300);
CREATE VIEW v_pr_agg AS SELECT sum(a) AS x FROM t_pr_agg;

SET automatic_parallel_replicas_mode = 0;
SET enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_allow_view_over_mergetree = 1;

-- Query-based parallel replicas only: this checks what `parallel_replicas_allow_view_over_mergetree`
-- does to the query sent to the replicas, and the plan-based implementation sends a plan fragment.
SET parallel_replicas_plan_based = 0;

SELECT count(), sum(x) FROM v_pr_agg SETTINGS parallel_replicas_local_plan = 0;
SELECT count(), sum(x) FROM v_pr_agg SETTINGS parallel_replicas_local_plan = 1;

SELECT if(explain LIKE '%v_pr_agg%', 'v_pr_agg', if(explain LIKE '%t_pr_agg%', 't_pr_agg', 'other'))
FROM viewExplain('EXPLAIN', '', (
    SELECT count() FROM v_pr_agg
    SETTINGS parallel_replicas_local_plan = 1
))
WHERE explain LIKE '%ReadFromRemoteParallelReplicas%';

DROP VIEW v_pr_agg;
DROP TABLE t_pr_agg;
