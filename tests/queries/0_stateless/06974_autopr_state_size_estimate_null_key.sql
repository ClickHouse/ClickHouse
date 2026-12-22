-- The state of the `NULL` key is stored outside the hash table, and must be included in the estimate
-- of the size of the aggregate states, also when it does not fit into one compressed block.

SET enable_parallel_replicas=1, automatic_parallel_replicas_mode=2, parallel_replicas_local_plan=1,
    parallel_replicas_for_non_replicated_merge_tree=1, max_parallel_replicas=3, cluster_for_parallel_replicas='parallel_replicas';

SET max_bytes_before_external_group_by=0, max_bytes_ratio_before_external_group_by=0;
SET use_query_condition_cache=0, optimize_aggregation_in_order=0, enable_adaptive_aggregator=0;
SET max_threads=2;

DROP TABLE IF EXISTS t;

CREATE TABLE t (k Nullable(UInt64), s String) ENGINE = MergeTree ORDER BY tuple();

-- Two parts, so the aggregation runs in two streams and the second query is converted to two-level.
SYSTEM STOP MERGES t;
INSERT INTO t SELECT NULL, randomString(256) FROM numbers(5000);
INSERT INTO t SELECT NULL, randomString(256) FROM numbers(5000);

SELECT k, groupArray(s) FROM t GROUP BY k FORMAT Null
    SETTINGS log_comment='06974_autopr_state_size_estimate_null_key_single_level', group_by_two_level_threshold=0, group_by_two_level_threshold_bytes=0;
SELECT k, groupArray(s) FROM t GROUP BY k FORMAT Null
    SETTINGS log_comment='06974_autopr_state_size_estimate_null_key_two_level', group_by_two_level_threshold=1, group_by_two_level_threshold_bytes=1;

SET enable_parallel_replicas=0, automatic_parallel_replicas_mode=0;

SYSTEM FLUSH LOGS query_log;

-- The state holds 10000 random strings of 256 bytes, which do not compress.
SELECT log_comment, ProfileEvents['RuntimeDataflowStatisticsOutputBytes'] BETWEEN 2e6 AND 3.5e6
FROM system.query_log
WHERE (event_date >= yesterday()) AND (event_time >= (NOW() - toIntervalMinute(15))) AND (current_database = currentDatabase())
    AND (log_comment LIKE '06974_autopr_state_size_estimate_null_key_%') AND (type = 'QueryFinish')
ORDER BY log_comment;

DROP TABLE t;
