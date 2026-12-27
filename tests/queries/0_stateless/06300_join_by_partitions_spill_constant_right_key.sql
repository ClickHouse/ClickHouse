-- A JOIN executed by partitions keeps the order of the left table, so a group that spills switches to MergeJoin.
-- The right key is a function that returns a constant column for a column argument.
CREATE TABLE jbp_l (p UInt8, k UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY (p, k);
CREATE TABLE jbp_r (p UInt8, k UInt64, w String) ENGINE = MergeTree PARTITION BY p ORDER BY (p, k);
INSERT INTO jbp_l SELECT 0, number FROM numbers(100);
INSERT INTO jbp_l SELECT 1 + number, 100000 + number FROM numbers(7);
INSERT INTO jbp_r SELECT 0, number, repeat('x', 1000) FROM numbers(100);
INSERT INTO jbp_r SELECT 2 + number, 100001 + number, 'y' FROM numbers(6);
INSERT INTO jbp_r SELECT 1, 200000 + number, repeat('y', 1000) FROM numbers(100);

SET query_plan_join_shard_by_partitions = 1, query_plan_join_shard_by_pk_ranges = 0, join_algorithm = 'hash', max_threads = 8,
    max_threads_min_free_memory_per_thread = 0, enable_join_runtime_filters = 0, max_bytes_before_external_join = 65536,
    max_bytes_ratio_before_external_join = 0, optimize_read_in_order = 1, query_plan_read_in_order_through_join = 1,
    force_primary_key_reverse_order = 0, query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0,
    enable_parallel_replicas = 0;
-- The test expects the right side to exceed a threshold in bytes, and its repeated values take no memory when deduplicated.
SET deduplicate_strings_on_read = 0;

SELECT l.k, r.w FROM jbp_l AS l ANY LEFT JOIN jbp_r AS r ON l.p = r.p AND l.k = byteSize(r.k) ORDER BY l.p, l.k
SETTINGS log_comment = '06300_join_by_partitions_spill_constant_right_key_byte_size';
SELECT l.k, r.w FROM jbp_l AS l ANY LEFT JOIN jbp_r AS r ON l.p = r.p AND l.k = ignore(r.k) ORDER BY l.p, l.k
SETTINGS log_comment = '06300_join_by_partitions_spill_constant_right_key_ignore';

SYSTEM FLUSH LOGS query_log;
-- Partitions 0 and 1 spill and switch on their own: more than one switch means the join ran by partitions.
SELECT log_comment, ProfileEvents['JoinSpillingHashJoinSwitchedToMergeJoin'] > 1 FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND log_comment IN ('06300_join_by_partitions_spill_constant_right_key_byte_size', '06300_join_by_partitions_spill_constant_right_key_ignore')
ORDER BY log_comment;

DROP TABLE jbp_l;
DROP TABLE jbp_r;
