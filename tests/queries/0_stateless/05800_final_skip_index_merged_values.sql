-- FINAL of engines that build values from several rows must not prune by an index over such a value.
SET use_skip_indexes = 1, use_skip_indexes_if_final = 1, use_skip_indexes_if_final_exact_mode = 1;

DROP TABLE IF EXISTS t_sum;
CREATE TABLE t_sum (k UInt64, v UInt64, INDEX idx_v v TYPE minmax GRANULARITY 1) ENGINE = SummingMergeTree(v) ORDER BY k;
SYSTEM STOP MERGES t_sum;
INSERT INTO t_sum VALUES (1, 1);
INSERT INTO t_sum VALUES (1, 1);
SELECT k, v FROM t_sum FINAL WHERE v = 2;
DROP TABLE t_sum;

DROP TABLE IF EXISTS t_agg;
CREATE TABLE t_agg (k UInt64, v SimpleAggregateFunction(sum, UInt64), INDEX idx_v v TYPE minmax GRANULARITY 1) ENGINE = AggregatingMergeTree ORDER BY k;
SYSTEM STOP MERGES t_agg;
INSERT INTO t_agg VALUES (1, 1);
INSERT INTO t_agg VALUES (1, 1);
SELECT k, v FROM t_agg FINAL WHERE v = 2;
DROP TABLE t_agg;

-- Each part is rejected by one of the two indexes, while the merged row matches both conditions.
DROP TABLE IF EXISTS t_coal;
CREATE TABLE t_coal (k UInt64, a Nullable(UInt64), b Nullable(UInt64), INDEX idx_a a TYPE minmax GRANULARITY 1, INDEX idx_b b TYPE minmax GRANULARITY 1) ENGINE = CoalescingMergeTree ORDER BY k;
SYSTEM STOP MERGES t_coal;
INSERT INTO t_coal VALUES (1, 1, NULL);
INSERT INTO t_coal VALUES (1, NULL, 2);
SELECT k, a, b FROM t_coal FINAL WHERE b = 2 AND a = 1;
DROP TABLE t_coal;

-- An index over a column that is not aggregated is still used.
DROP TABLE IF EXISTS t_agg_plain;
CREATE TABLE t_agg_plain (k UInt64, p UInt64, v SimpleAggregateFunction(sum, UInt64), INDEX idx_p p TYPE minmax GRANULARITY 1) ENGINE = AggregatingMergeTree ORDER BY k
SETTINGS allow_dimensions_outside_sorting_key = 1;
INSERT INTO t_agg_plain VALUES (1, 1, 1);
SELECT k, p, v FROM t_agg_plain FINAL WHERE p = 1 SETTINGS force_data_skipping_indices = 'idx_p';
DROP TABLE t_agg_plain;

-- The replicas of the distributed index analysis must not use the index either: their analysis query is not FINAL.
DROP TABLE IF EXISTS t_sum_dist;
CREATE TABLE t_sum_dist (k UInt64, v UInt64, INDEX idx_v v TYPE minmax GRANULARITY 1) ENGINE = SummingMergeTree(v) ORDER BY k
SETTINGS distributed_index_analysis_min_parts_to_activate = 0, distributed_index_analysis_min_indexes_bytes_to_activate = 0;
SYSTEM STOP MERGES t_sum_dist;
INSERT INTO t_sum_dist VALUES (1, 1);
INSERT INTO t_sum_dist VALUES (1, 1);
SELECT k, v FROM t_sum_dist FINAL WHERE v = 2
SETTINGS allow_experimental_parallel_reading_from_replicas = 0, cluster_for_parallel_replicas = 'parallel_replicas',
    distributed_index_analysis = 1, distributed_index_analysis_for_non_shared_merge_tree = 1, send_logs_level = 'error';
DROP TABLE t_sum_dist;

-- `AggregatingMergeTree` aggregates a column that is only an input of a sorting key expression.
DROP TABLE IF EXISTS t_agg_key;
CREATE TABLE t_agg_key (v SimpleAggregateFunction(sum, UInt64), INDEX idx_v v TYPE minmax GRANULARITY 1) ENGINE = AggregatingMergeTree ORDER BY intDiv(v, 100);
SYSTEM STOP MERGES t_agg_key;
INSERT INTO t_agg_key VALUES (1);
INSERT INTO t_agg_key VALUES (1);
SELECT v FROM t_agg_key FINAL WHERE v = 2;
DROP TABLE t_agg_key;

-- Nor an input of the partition key.
DROP TABLE IF EXISTS t_agg_part;
CREATE TABLE t_agg_part (k UInt64, v SimpleAggregateFunction(sum, UInt64), INDEX idx_v v TYPE minmax GRANULARITY 1) ENGINE = AggregatingMergeTree PARTITION BY intDiv(v, 100) ORDER BY k;
SYSTEM STOP MERGES t_agg_part;
INSERT INTO t_agg_part VALUES (1, 1);
INSERT INTO t_agg_part VALUES (1, 1);
SELECT k, v FROM t_agg_part FINAL WHERE v = 2;
DROP TABLE t_agg_part;

-- An index over an expression of a sorting key column is still used.
DROP TABLE IF EXISTS t_key_expression;
CREATE TABLE t_key_expression (k String, v UInt64, INDEX idx_k lower(k) TYPE set(0) GRANULARITY 1) ENGINE = SummingMergeTree(v) ORDER BY k;
INSERT INTO t_key_expression VALUES ('A', 1);
SELECT k, v FROM t_key_expression FINAL WHERE lower(k) = 'a' SETTINGS force_data_skipping_indices = 'idx_k';
DROP TABLE t_key_expression;

-- An index over a subcolumn of a kept column is still used.
DROP TABLE IF EXISTS t_sum_tuple_key;
CREATE TABLE t_sum_tuple_key (k Tuple(a UInt64, b UInt64), v UInt64, INDEX idx k.a TYPE minmax GRANULARITY 1) ENGINE = SummingMergeTree(v) ORDER BY k;
SYSTEM STOP MERGES t_sum_tuple_key;
INSERT INTO t_sum_tuple_key VALUES ((1, 2), 1);
INSERT INTO t_sum_tuple_key VALUES ((1, 2), 1);
SELECT k, v FROM t_sum_tuple_key FINAL WHERE k.a = 1 SETTINGS force_data_skipping_indices = 'idx';
DROP TABLE t_sum_tuple_key;

-- With `allow_tuple_element_aggregation = 0` `AggregatingMergeTree` copies a tuple unchanged, whatever its elements are.
DROP TABLE IF EXISTS t_agg_tuple_plain;
CREATE TABLE t_agg_tuple_plain (k UInt64, p Tuple(a SimpleAggregateFunction(sum, UInt64)), INDEX idx_p toString(p) TYPE minmax GRANULARITY 1)
ENGINE = AggregatingMergeTree ORDER BY k SETTINGS allow_tuple_element_aggregation = 0;
INSERT INTO t_agg_tuple_plain VALUES (1, tuple(1));
SELECT k, p FROM t_agg_tuple_plain FINAL WHERE toString(p) = '(1)' SETTINGS force_data_skipping_indices = 'idx_p';
DROP TABLE t_agg_tuple_plain;

-- With `allow_tuple_element_aggregation = 1` it aggregates the tuple elements, except the elements of the sorting key.
DROP TABLE IF EXISTS t_agg_tuple_elements;
CREATE TABLE t_agg_tuple_elements (metrics Tuple(id UInt64, v SimpleAggregateFunction(sum, UInt64)),
    INDEX idx_id metrics.id TYPE minmax GRANULARITY 1, INDEX idx_v metrics.v TYPE minmax GRANULARITY 1)
ENGINE = AggregatingMergeTree ORDER BY metrics.id SETTINGS allow_tuple_element_aggregation = 1;
SYSTEM STOP MERGES t_agg_tuple_elements;
INSERT INTO t_agg_tuple_elements VALUES ((1, 1));
INSERT INTO t_agg_tuple_elements VALUES ((1, 1));
SELECT metrics FROM t_agg_tuple_elements FINAL WHERE metrics.id = 1 SETTINGS force_data_skipping_indices = 'idx_id';
SELECT metrics FROM t_agg_tuple_elements FINAL WHERE metrics.v = 2;
DROP TABLE t_agg_tuple_elements;
