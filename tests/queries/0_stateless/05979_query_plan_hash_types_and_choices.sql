-- Tags: no-old-analyzer

-- More cases for the `ShapeHash` of the plan in `system.query_log.query_plan` (see
-- `05876_query_plan_hash`): type parameters decided by literals, query parameters, parallel
-- replicas, and choices of the optimizer. Queries are told apart by `log_comment`, and each group
-- is named by the prefix of its comments.

DROP TABLE IF EXISTS t_plan_hash_types;
DROP TABLE IF EXISTS t_plan_hash_right_types;
DROP TABLE IF EXISTS t_plan_hash_replacing;
DROP TABLE IF EXISTS t_plan_hash_merge_1;
DROP TABLE IF EXISTS t_plan_hash_merge_2;
DROP TABLE IF EXISTS t_plan_hash_aggregate_projection;
DROP DICTIONARY IF EXISTS t_plan_hash_dictionary_1;
DROP DICTIONARY IF EXISTS t_plan_hash_dictionary_2;
DROP TABLE IF EXISTS t_plan_hash_dictionary_source;

CREATE TABLE t_plan_hash_types (k UInt64, a UInt32, b UInt32, s String, n UInt8)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 64;
INSERT INTO t_plan_hash_types SELECT number, number % 97, number % 13, toString(number % 7), number % 200 FROM numbers(1000);

CREATE TABLE t_plan_hash_right_types (k UInt64, c UInt32) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_plan_hash_right_types SELECT number, number % 11 FROM numbers(500);

CREATE TABLE t_plan_hash_replacing (k UInt64, a UInt64) ENGINE = ReplacingMergeTree ORDER BY k;
INSERT INTO t_plan_hash_replacing SELECT number % 100, number FROM numbers(1000);

CREATE TABLE t_plan_hash_merge_1 (a UInt64) ENGINE = MergeTree ORDER BY a;
CREATE TABLE t_plan_hash_merge_2 (a UInt64) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_plan_hash_merge_1 SELECT number FROM numbers(1000);
INSERT INTO t_plan_hash_merge_2 SELECT number FROM numbers(1000);

CREATE TABLE t_plan_hash_aggregate_projection (k UInt64, a UInt64, b UInt64, PROJECTION sums (SELECT b, sum(a) GROUP BY b))
ENGINE = MergeTree ORDER BY k;
INSERT INTO t_plan_hash_aggregate_projection SELECT number, number, number % 10 FROM numbers(1000);

-- Two dictionaries with the same columns.
CREATE TABLE t_plan_hash_dictionary_source (id UInt64, v UInt64) ENGINE = Memory;
INSERT INTO t_plan_hash_dictionary_source VALUES (1, 10), (2, 20);
CREATE DICTIONARY t_plan_hash_dictionary_1 (id UInt64, v UInt64) PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE 't_plan_hash_dictionary_source' WHERE 'id = 1')) LAYOUT(FLAT()) LIFETIME(0);
CREATE DICTIONARY t_plan_hash_dictionary_2 (id UInt64, v UInt64) PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE 't_plan_hash_dictionary_source' WHERE 'id = 2')) LAYOUT(FLAT()) LIFETIME(0);

SET log_query_plans = 1;
SET enable_parallel_replicas = 0;

-- Equal across constants.

-- Type parameters a literal decides: precision and scale of a `Decimal`, time zone and precision of
-- a time, size of a `FixedString`.
SELECT sum(toDecimal64(a, 2)) FROM t_plan_hash_types SETTINGS log_comment = 'same_decimal_scale_1' FORMAT Null;
SELECT sum(toDecimal64(a, 4)) FROM t_plan_hash_types SETTINGS log_comment = 'same_decimal_scale_2' FORMAT Null;
SELECT sum(CAST(a, 'Decimal(9, 2)')) FROM t_plan_hash_types SETTINGS log_comment = 'same_decimal_precision_1' FORMAT Null;
SELECT sum(CAST(a, 'Decimal(18, 2)')) FROM t_plan_hash_types SETTINGS log_comment = 'same_decimal_precision_2' FORMAT Null;
SELECT max(toDateTime(a, 'UTC')) FROM t_plan_hash_types SETTINGS log_comment = 'same_time_zone_1' FORMAT Null;
SELECT max(toDateTime(a, 'Asia/Tokyo')) FROM t_plan_hash_types SETTINGS log_comment = 'same_time_zone_2' FORMAT Null;
SELECT max(toDateTime64(a, 3)) FROM t_plan_hash_types SETTINGS log_comment = 'same_time_precision_1' FORMAT Null;
SELECT max(toDateTime64(a, 6)) FROM t_plan_hash_types SETTINGS log_comment = 'same_time_precision_2' FORMAT Null;
SELECT max(toFixedString(s, 4)) FROM t_plan_hash_types SETTINGS log_comment = 'same_fixed_string_1' FORMAT Null;
SELECT max(toFixedString(s, 8)) FROM t_plan_hash_types SETTINGS log_comment = 'same_fixed_string_2' FORMAT Null;

-- Query parameters.
SET param_low = 5;
SELECT count() FROM t_plan_hash_types WHERE a > {low:UInt64} SETTINGS log_comment = 'same_query_parameter_1' FORMAT Null;
SET param_low = 500;
SELECT count() FROM t_plan_hash_types WHERE a > {low:UInt64} SETTINGS log_comment = 'same_query_parameter_2' FORMAT Null;

SELECT count() FROM t_plan_hash_replacing FINAL WHERE a > 5 SETTINGS log_comment = 'same_final_1' FORMAT Null;
SELECT count() FROM t_plan_hash_replacing FINAL WHERE a > 500 SETTINGS log_comment = 'same_final_2' FORMAT Null;

SELECT a % 5, count() FROM t_plan_hash_types GROUP BY ROLLUP(a % 5) SETTINGS log_comment = 'same_rollup_1' FORMAT Null;
SELECT a % 7, count() FROM t_plan_hash_types GROUP BY ROLLUP(a % 7) SETTINGS log_comment = 'same_rollup_2' FORMAT Null;

SELECT count() FROM merge(currentDatabase(), '^t_plan_hash_merge_[12]$') WHERE a > 5 SETTINGS log_comment = 'same_merge_1' FORMAT Null;
SELECT count() FROM merge(currentDatabase(), '^t_plan_hash_merge_[12]$') WHERE a > 500 SETTINGS log_comment = 'same_merge_2' FORMAT Null;

-- Parallel replicas, with and without a local plan for the initiator's own replica: what the replicas
-- send is named after its expressions.
-- The aggregate keeps its literal, and is not answered from the statistics of the parts.
SELECT max(a + 1) FROM t_plan_hash_types
SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_min_number_of_rows_per_replica = 0,
    automatic_parallel_replicas_mode = 0, optimize_use_implicit_projections = 0, optimize_arithmetic_operations_in_aggregate_functions = 0,
    parallel_replicas_local_plan = 1,
    log_comment = 'same_parallel_replicas_local_plan_1' FORMAT Null;
SELECT max(a + 7) FROM t_plan_hash_types
SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_min_number_of_rows_per_replica = 0,
    automatic_parallel_replicas_mode = 0, optimize_use_implicit_projections = 0, optimize_arithmetic_operations_in_aggregate_functions = 0,
    parallel_replicas_local_plan = 1,
    log_comment = 'same_parallel_replicas_local_plan_2' FORMAT Null;
SELECT max(a + 1) FROM t_plan_hash_types
SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_min_number_of_rows_per_replica = 0,
    automatic_parallel_replicas_mode = 0, optimize_use_implicit_projections = 0, optimize_arithmetic_operations_in_aggregate_functions = 0,
    parallel_replicas_local_plan = 0,
    log_comment = 'same_parallel_replicas_remote_plan_1' FORMAT Null;
SELECT max(a + 7) FROM t_plan_hash_types
SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_min_number_of_rows_per_replica = 0,
    automatic_parallel_replicas_mode = 0, optimize_use_implicit_projections = 0, optimize_arithmetic_operations_in_aggregate_functions = 0,
    parallel_replicas_local_plan = 0,
    log_comment = 'same_parallel_replicas_remote_plan_2' FORMAT Null;

-- Different when a choice differs.

SELECT a, b, count() FROM t_plan_hash_types GROUP BY ROLLUP(a, b) SETTINGS log_comment = 'different_rollup_cube_1' FORMAT Null;
SELECT a, b, count() FROM t_plan_hash_types GROUP BY CUBE(a, b) SETTINGS log_comment = 'different_rollup_cube_2' FORMAT Null;

SELECT * FROM t_plan_hash_types ORDER BY a LIMIT 3
SETTINGS query_plan_optimize_lazy_materialization = 0, log_comment = 'different_lazy_materialization_1' FORMAT Null;
SELECT * FROM t_plan_hash_types ORDER BY a LIMIT 3
SETTINGS query_plan_optimize_lazy_materialization = 1, query_plan_max_limit_for_lazy_materialization = 10,
    log_comment = 'different_lazy_materialization_2' FORMAT Null;

SELECT count() FROM t_plan_hash_types AS l JOIN t_plan_hash_right_types AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0, join_runtime_filter_min_probe_rows = 0,
    log_comment = 'different_join_runtime_filters_1' FORMAT Null;
SELECT count() FROM t_plan_hash_types AS l JOIN t_plan_hash_right_types AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', query_plan_join_swap_table = 'false', enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0,
    log_comment = 'different_join_runtime_filters_2' FORMAT Null;

SELECT max(s) FROM t_plan_hash_types WHERE b = 3 SETTINGS optimize_move_to_prewhere = 0, log_comment = 'different_prewhere_1' FORMAT Null;
SELECT max(s) FROM t_plan_hash_types WHERE b = 3 SETTINGS optimize_move_to_prewhere = 1, log_comment = 'different_prewhere_2' FORMAT Null;

SELECT b, sum(a) FROM t_plan_hash_aggregate_projection GROUP BY b
SETTINGS optimize_use_projections = 0, log_comment = 'different_aggregate_projection_1' FORMAT Null;
SELECT b, sum(a) FROM t_plan_hash_aggregate_projection GROUP BY b
SETTINGS optimize_use_projections = 1, log_comment = 'different_aggregate_projection_2' FORMAT Null;

SELECT max(a + 1) FROM t_plan_hash_types
SETTINGS enable_parallel_replicas = 0, optimize_use_implicit_projections = 0, optimize_arithmetic_operations_in_aggregate_functions = 0,
    log_comment = 'different_parallel_replicas_1' FORMAT Null;
SELECT max(a + 1) FROM t_plan_hash_types
SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_min_number_of_rows_per_replica = 0,
    automatic_parallel_replicas_mode = 0, optimize_use_implicit_projections = 0, optimize_arithmetic_operations_in_aggregate_functions = 0,
    log_comment = 'different_parallel_replicas_2' FORMAT Null;

SELECT max(v) FROM t_plan_hash_dictionary_1 SETTINGS log_comment = 'different_dictionary_1' FORMAT Null;
SELECT max(v) FROM t_plan_hash_dictionary_2 SETTINGS log_comment = 'different_dictionary_2' FORMAT Null;

-- One constant used twice is one computed column, two constants are two: the plans differ. Unless
-- the constants are taken out of the aggregates, which leaves `sum(a)` and `max(a)` in both.
SELECT sum(a + 5), max(a + 5) FROM t_plan_hash_types
SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0, log_comment = 'different_shared_constant_1' FORMAT Null;
SELECT sum(a + 5), max(a + 6) FROM t_plan_hash_types
SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0, log_comment = 'different_shared_constant_2' FORMAT Null;
SELECT sum(a + 5), max(a + 5) FROM t_plan_hash_types
SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 1, log_comment = 'same_shared_constant_rewritten_1' FORMAT Null;
SELECT sum(a + 5), max(a + 6) FROM t_plan_hash_types
SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 1, log_comment = 'same_shared_constant_rewritten_2' FORMAT Null;

SET log_query_plans = 0;
SYSTEM FLUSH LOGS query_log;

SELECT
    replaceRegexpOne(log_comment, '_[0-9]+$', '') AS group_name,
    count() AS queries,
    uniqExact(JSONExtractString(toJSONString(query_plan), 'ShapeHash')) AS hashes,
    countIf(NOT match(JSONExtractString(toJSONString(query_plan), 'ShapeHash'), '^[0-9a-f]{16}$')) AS missing
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query
  AND match(log_comment, '^(same|different)')
GROUP BY group_name
ORDER BY group_name;

DROP TABLE t_plan_hash_types;
DROP TABLE t_plan_hash_right_types;
DROP TABLE t_plan_hash_replacing;
DROP TABLE t_plan_hash_merge_1;
DROP TABLE t_plan_hash_merge_2;
DROP TABLE t_plan_hash_aggregate_projection;
DROP DICTIONARY t_plan_hash_dictionary_1;
DROP DICTIONARY t_plan_hash_dictionary_2;
DROP TABLE t_plan_hash_dictionary_source;
