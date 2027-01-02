-- A final aggregation below `ORDER BY <aggregate> LIMIT n` writes only the best groups of each bucket of its hash
-- table, so the cost of its output does not grow with the number of groups. The merge of partial aggregations writes
-- all groups. With many wide keys on a few nodes, the aggregation on one node is then the cheaper plan.

DROP TABLE IF EXISTS t_top_k_output;
CREATE TABLE t_top_k_output (k String, v UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = '';
INSERT INTO t_top_k_output SELECT toString(number), number FROM numbers(1000);

SET explain_query_plan_default = 'legacy';
SET make_distributed_plan = 1, enable_cascades_optimizer = 1, distributed_plan_execute_locally = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, max_rows_to_group_by = 0;
SET query_plan_enable_optimizations = 1, query_plan_push_down_limit = 1;
SET distributed_plan_force_shuffle_aggregation = 0;
SET param__internal_cascades_cluster_node_count = 3;
-- 10 million rows, 4 million groups, keys of 500 bytes.
SET param__internal_join_table_stat_hints = '{"t_top_k_output": {"cardinality": 10000000, "avg_row_bytes": 508, "column_bytes": {"k": 500, "v": 8}, "distinct_keys": {"k": 4000000}}}';

SELECT '-- the best groups only: one node';
EXPLAIN SELECT k, count() AS c FROM t_top_k_output GROUP BY k ORDER BY c DESC LIMIT 10
SETTINGS query_plan_aggregation_bucket_top_k = 1, group_by_two_level_threshold = 100000, max_threads = 4;

SELECT '-- the best groups only, selected by the lowest count and by the value of another aggregate: one node';
EXPLAIN SELECT k, count() AS c FROM t_top_k_output GROUP BY k ORDER BY c ASC LIMIT 10
SETTINGS query_plan_aggregation_bucket_top_k = 1, group_by_two_level_threshold = 100000, max_threads = 4;
EXPLAIN SELECT k, avg(v) AS a FROM t_top_k_output GROUP BY k ORDER BY a DESC LIMIT 10
SETTINGS query_plan_aggregation_bucket_top_k = 1, group_by_two_level_threshold = 100000, max_threads = 4;

SELECT '-- all groups, because the selection is off: distributed';
EXPLAIN SELECT k, count() AS c FROM t_top_k_output GROUP BY k ORDER BY c DESC LIMIT 10
SETTINGS query_plan_aggregation_bucket_top_k = 0;

SELECT '-- all groups, because the order is not by an aggregate: distributed';
EXPLAIN SELECT k, count() AS c FROM t_top_k_output GROUP BY k ORDER BY length(k), k LIMIT 10
SETTINGS query_plan_aggregation_bucket_top_k = 1;

SELECT '-- all groups, because the hash table is too small for buckets: distributed';
EXPLAIN SELECT k, count() AS c FROM t_top_k_output GROUP BY k ORDER BY c DESC LIMIT 10
SETTINGS query_plan_aggregation_bucket_top_k = 1, group_by_two_level_threshold = 5000000, group_by_two_level_threshold_bytes = 0;

SELECT '-- all groups, because the hash table of each thread is too small for buckets: distributed';
EXPLAIN SELECT k, count() AS c FROM t_top_k_output GROUP BY k ORDER BY c DESC LIMIT 10
SETTINGS query_plan_aggregation_bucket_top_k = 1, group_by_two_level_threshold = 1500000, group_by_two_level_threshold_bytes = 0, max_threads = 4;

SELECT '-- all groups, because one thread without external aggregation has no buckets: distributed';
EXPLAIN SELECT k, count() AS c FROM t_top_k_output GROUP BY k ORDER BY c DESC LIMIT 10
SETTINGS query_plan_aggregation_bucket_top_k = 1, group_by_two_level_threshold = 100000, max_threads = 1,
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;

SELECT '-- all groups, because a bucket has less than 64 groups for each row of the limit: distributed';
EXPLAIN SELECT k, sum(v) AS s FROM t_top_k_output GROUP BY k ORDER BY s DESC LIMIT 1000
SETTINGS query_plan_aggregation_bucket_top_k = 1, group_by_two_level_threshold = 100000, max_threads = 4;

SELECT '-- the best groups only, selected by a sum of narrow integers, and not with less than 64 groups for each row: one node, distributed';
EXPLAIN SELECT k, sum(toUInt32(v)) AS s FROM t_top_k_output GROUP BY k ORDER BY s DESC LIMIT 10
SETTINGS query_plan_aggregation_bucket_top_k = 1, group_by_two_level_threshold = 100000, max_threads = 4;
EXPLAIN SELECT k, sum(toUInt32(v)) AS s FROM t_top_k_output GROUP BY k ORDER BY s DESC LIMIT 1000
SETTINGS query_plan_aggregation_bucket_top_k = 1, group_by_two_level_threshold = 100000, max_threads = 4;

DROP TABLE t_top_k_output;
