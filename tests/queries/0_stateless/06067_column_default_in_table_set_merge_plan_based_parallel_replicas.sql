-- A `Merge` read shares one registry of the sets of `DEFAULT p IN table` among the reads of its children, so that
-- the set is built once for the whole read. Plan-based parallel replicas clone the reads of the children into the
-- local fragment of the plan (`QueryPlan::cloneSubtree`), and the clones must keep sharing that registry.

DROP TABLE IF EXISTS t_default_set_merge_pr_1;
DROP TABLE IF EXISTS t_default_set_merge_pr_2;
DROP TABLE IF EXISTS t_default_set_merge_pr_3;
DROP TABLE IF EXISTS keys_default_set_merge_pr;

CREATE TABLE keys_default_set_merge_pr (p UInt64) ENGINE = MergeTree ORDER BY p;
INSERT INTO keys_default_set_merge_pr SELECT number * 2 FROM numbers(50);

CREATE TABLE t_default_set_merge_pr_1 (p UInt64) ENGINE = MergeTree ORDER BY p;
CREATE TABLE t_default_set_merge_pr_2 (p UInt64) ENGINE = MergeTree ORDER BY p;
CREATE TABLE t_default_set_merge_pr_3 (p UInt64) ENGINE = MergeTree ORDER BY p;
INSERT INTO t_default_set_merge_pr_1 SELECT number FROM numbers(100);
INSERT INTO t_default_set_merge_pr_2 SELECT number FROM numbers(100);
INSERT INTO t_default_set_merge_pr_3 SELECT number FROM numbers(100);

ALTER TABLE t_default_set_merge_pr_1 ADD COLUMN f UInt8 DEFAULT p IN keys_default_set_merge_pr;
ALTER TABLE t_default_set_merge_pr_2 ADD COLUMN f UInt8 DEFAULT p IN keys_default_set_merge_pr;
ALTER TABLE t_default_set_merge_pr_3 ADD COLUMN f UInt8 DEFAULT p IN keys_default_set_merge_pr;

SELECT sum(f) FROM merge(currentDatabase(), '^t_default_set_merge_pr_')
SETTINGS enable_parallel_replicas = 1, parallel_replicas_for_non_replicated_merge_tree = 1, max_parallel_replicas = 3,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost', parallel_replicas_plan_based = 1,
    parallel_replicas_local_plan = 1, automatic_parallel_replicas_mode = 0, parallel_replicas_allow_merge_tables = 1,
    log_comment = 'default_set_merge_plan_based_parallel_replicas';

SYSTEM FLUSH LOGS query_log;

-- The local fragment builds the set at most once (not at all if the remote replicas read every child).
SELECT ProfileEvents['SetsBuiltFromSubquery'] <= 1
FROM system.query_log
WHERE current_database = currentDatabase() AND is_initial_query AND type = 'QueryFinish'
    AND log_comment = 'default_set_merge_plan_based_parallel_replicas';

DROP TABLE t_default_set_merge_pr_1;
DROP TABLE t_default_set_merge_pr_2;
DROP TABLE t_default_set_merge_pr_3;
DROP TABLE keys_default_set_merge_pr;
