-- A session setting that changes the result type of a key function (here it adds `Nullable`) changes the value
-- the same expression has for some rows: the key is built under the server settings, where a NULL row is stored
-- as a default value, while the query sees NULL. Matching the two by name pruned such rows away.
-- https://github.com/ClickHouse/ClickHouse/pull/109196

SET optimize_use_implicit_projections = 1;

DROP TABLE IF EXISTS t_null_plain;
DROP TABLE IF EXISTS t_null_pk;
DROP TABLE IF EXISTS t_null_minmax;
DROP TABLE IF EXISTS t_null_set;
DROP TABLE IF EXISTS t_null_json;
DROP TABLE IF EXISTS t_null_sample;
DROP TABLE IF EXISTS t_null_sample_prune;
DROP TABLE IF EXISTS t_null_greatest;
DROP TABLE IF EXISTS t_variant_key;
DROP TABLE IF EXISTS t_concat_key;
DROP TABLE IF EXISTS t_concat_dynamic;
DROP TABLE IF EXISTS t_json_dynamic;
DROP TABLE IF EXISTS t_json_variant;
DROP TABLE IF EXISTS t_count_dynamic;
DROP TABLE IF EXISTS t_interval_key;
DROP TABLE IF EXISTS t_interval_partition;
DROP TABLE IF EXISTS t_least_partition;

CREATE TABLE t_null_plain (x Nullable(UInt32), v UInt32) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_null_plain VALUES (5, 1);
INSERT INTO t_null_plain VALUES (NULL, 2);

CREATE TABLE t_null_pk (x Nullable(UInt32), v UInt32) ENGINE = MergeTree ORDER BY toUInt32OrDefault(x) SETTINGS index_granularity = 1;
INSERT INTO t_null_pk VALUES (5, 1);
INSERT INTO t_null_pk VALUES (NULL, 2);

CREATE TABLE t_null_minmax (x Nullable(UInt32), v UInt32, INDEX i_x toUInt32OrDefault(x) TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY v SETTINGS index_granularity = 1;
INSERT INTO t_null_minmax VALUES (5, 1);
INSERT INTO t_null_minmax VALUES (NULL, 2);

CREATE TABLE t_null_set (x Nullable(UInt32), v UInt32, INDEX i_x toUInt32OrDefault(x) TYPE set(100) GRANULARITY 1)
ENGINE = MergeTree ORDER BY v SETTINGS index_granularity = 1;
INSERT INTO t_null_set VALUES (5, 1);
INSERT INTO t_null_set VALUES (NULL, 2);

CREATE TABLE t_null_json (s String, v UInt32) ENGINE = MergeTree ORDER BY JSON_VALUE(s, '$.a') SETTINGS index_granularity = 1;
INSERT INTO t_null_json VALUES ('{"a":"x"}', 1);
INSERT INTO t_null_json VALUES ('{"b":"y"}', 2);

CREATE TABLE t_null_sample (x Nullable(UInt32), v UInt32) ENGINE = MergeTree ORDER BY toUInt32OrDefault(x) SAMPLE BY toUInt32OrDefault(x);
INSERT INTO t_null_sample VALUES (1, 1), (2, 2), (3, 3), (NULL, 4);

CREATE TABLE t_null_sample_prune (x Nullable(UInt32), v UInt32) ENGINE = MergeTree
ORDER BY intHash32(toUInt32OrDefault(x)) SAMPLE BY intHash32(toUInt32OrDefault(x)) SETTINGS index_granularity = 1;
INSERT INTO t_null_sample_prune SELECT if(number % 4 = 0, NULL, number), number FROM numbers(100);

CREATE TABLE t_null_greatest (x Nullable(UInt32), y Nullable(UInt32), a UInt32, v UInt32, INDEX i_a greatest(a, v) TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY greatest(x, y) SETTINGS allow_nullable_key = 1, index_granularity = 1;
INSERT INTO t_null_greatest VALUES (NULL, 1, 7, 2), (5, 1, 8, 1);

CREATE TABLE t_variant_key (p UInt8, c UInt8, d Decimal64(3), f Float64) ENGINE = MergeTree PARTITION BY p ORDER BY toString(if(c, d, f));
INSERT INTO t_variant_key VALUES (1, 1, 1.5, 2.5), (2, 0, 3.5, 4.5);

CREATE TABLE t_concat_key (a Array(UInt8), b UInt8, v UInt32,
    INDEX i_c length(concat(a, b)) TYPE set(100) GRANULARITY 1, INDEX i_s concat(toString(v), 'x') TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY length(concat(a, b)) SETTINGS index_granularity = 1;
INSERT INTO t_concat_key VALUES ([1], 2, 1);

CREATE TABLE t_concat_dynamic (d Dynamic, b UInt8, v UInt32) ENGINE = MergeTree ORDER BY length(concat(d, b))
SETTINGS allow_nullable_key = 1, index_granularity = 1;
INSERT INTO t_concat_dynamic VALUES ([1]::Array(UInt8), 2, 1);

CREATE TABLE t_json_dynamic (s Dynamic, v UInt32, INDEX i_j JSON_VALUE(s, '$.a') TYPE set(100) GRANULARITY 1)
ENGINE = MergeTree ORDER BY JSON_VALUE(s, '$.a') SETTINGS allow_nullable_key = 1, index_granularity = 1;
INSERT INTO t_json_dynamic VALUES ('{"a":"x"}', 1), ('{"b":"y"}', 2);

CREATE TABLE t_json_variant (s Variant(String, UInt64), v UInt32) ENGINE = MergeTree ORDER BY JSON_VALUE(s, '$.a')
SETTINGS allow_nullable_key = 1, index_granularity = 1;
INSERT INTO t_json_variant VALUES ('{"a":"x"}', 1), ('{"b":"y"}', 2);

CREATE TABLE t_count_dynamic (a Dynamic, v UInt32) ENGINE = MergeTree ORDER BY dynamicType(arrayCount(a)) SETTINGS index_granularity = 1;
INSERT INTO t_count_dynamic VALUES ([1, 0, 1]::Array(UInt8), 1);

CREATE TABLE t_interval_key (ts DateTime('America/New_York'), v UInt32) ENGINE = MergeTree ORDER BY toStartOfInterval(ts, INTERVAL 1 DAY);
INSERT INTO t_interval_key VALUES (0, 1);

CREATE TABLE t_interval_partition (ts DateTime('America/New_York'), v UInt32) ENGINE = MergeTree
PARTITION BY toStartOfInterval(ts, INTERVAL 1 DAY) ORDER BY v SETTINGS index_granularity = 1;
INSERT INTO t_interval_partition VALUES (0, 1);

CREATE TABLE t_least_partition (a Nullable(UInt32), b Nullable(UInt32)) ENGINE = MergeTree
PARTITION BY least(a, b) ORDER BY ifNull(least(a, b), 100) SETTINGS allow_nullable_key = 1, index_granularity = 1;
INSERT INTO t_least_partition SELECT number, NULL FROM numbers(8);

SELECT '-- baseline session: the key and the skip indexes are used';
SELECT v FROM t_null_pk WHERE toUInt32OrDefault(x) = 5 SETTINGS force_primary_key = 1;
SELECT v FROM t_null_pk WHERE toUInt32OrDefault(x) IS NULL;
SELECT v FROM t_null_minmax WHERE toUInt32OrDefault(x) = 5 SETTINGS force_data_skipping_indices = 'i_x', use_query_condition_cache = 0;
SELECT v FROM t_null_set WHERE toUInt32OrDefault(x) = 5 SETTINGS force_data_skipping_indices = 'i_x', use_query_condition_cache = 0;
SELECT v FROM t_null_json WHERE JSON_VALUE(s, '$.a') = 'x' SETTINGS force_primary_key = 1;
SELECT min(toUInt32OrDefault(x)), max(toUInt32OrDefault(x)) FROM t_null_pk;
SELECT count() FROM t_null_sample SAMPLE 1/2 OFFSET 0;
SELECT count() FROM t_null_sample SAMPLE 1/2 OFFSET 1/2;
SELECT count() FROM t_null_sample_prune SAMPLE 1/10;
SELECT count() FROM t_null_sample_prune SAMPLE 1/10 OFFSET 1/2;
SELECT count() FROM (EXPLAIN indexes = 1 SELECT count() FROM t_null_sample_prune SAMPLE 1/10 SETTINGS enable_parallel_replicas = 0) WHERE explain ILIKE '%Condition: %intHash32(toUInt32OrDefault(x)) in %';
SELECT count() FROM (EXPLAIN indexes = 1 SELECT count() FROM t_null_sample_prune SAMPLE 1/10 OFFSET 1/2 SETTINGS enable_parallel_replicas = 0) WHERE explain ILIKE '%Condition: %intHash32(toUInt32OrDefault(x)) in %';

SELECT '-- cast_keep_nullable = 1: the NULL row is found, the same as without a key';
SET cast_keep_nullable = 1;
SELECT v FROM t_null_plain WHERE toUInt32OrDefault(x) IS NULL;
SELECT v FROM t_null_pk WHERE toUInt32OrDefault(x) IS NULL;
SELECT v FROM t_null_pk WHERE toUInt32OrDefault(x) IS NULL SETTINGS force_primary_key = 1; -- { serverError INDEX_NOT_USED }
SELECT v FROM t_null_minmax WHERE toUInt32OrDefault(x) IS NULL SETTINGS use_query_condition_cache = 0;
SELECT v FROM t_null_minmax WHERE toUInt32OrDefault(x) IS NULL SETTINGS force_data_skipping_indices = 'i_x'; -- { serverError INDEX_NOT_USED }
SELECT v FROM t_null_set WHERE toUInt32OrDefault(x) IS NULL SETTINGS use_query_condition_cache = 0;
SELECT v FROM t_null_set WHERE toUInt32OrDefault(x) IS NULL SETTINGS force_data_skipping_indices = 'i_x'; -- { serverError INDEX_NOT_USED }
SELECT v FROM t_null_pk WHERE toUInt32OrDefault(x) = 5;
SELECT min(toUInt32OrDefault(x)), max(toUInt32OrDefault(x)) FROM t_null_plain;
SELECT min(toUInt32OrDefault(x)), max(toUInt32OrDefault(x)) FROM t_null_pk;
SELECT '-- the two halves of a sample still cover every row';
SELECT count() FROM t_null_sample SAMPLE 1/2 OFFSET 0;
SELECT count() FROM t_null_sample SAMPLE 1/2 OFFSET 1/2;
SELECT '-- the sample bounds are on the stored key, so they still prune it';
SELECT count() FROM t_null_sample_prune SAMPLE 1/10;
SELECT count() FROM t_null_sample_prune SAMPLE 1/10 OFFSET 1/2;
SELECT count() FROM (EXPLAIN indexes = 1 SELECT count() FROM t_null_sample_prune SAMPLE 1/10 SETTINGS enable_parallel_replicas = 0) WHERE explain ILIKE '%Condition: %intHash32(toUInt32OrDefault(x)) in %';
SELECT count() FROM (EXPLAIN indexes = 1 SELECT count() FROM t_null_sample_prune SAMPLE 1/10 OFFSET 1/2 SETTINGS enable_parallel_replicas = 0) WHERE explain ILIKE '%Condition: %intHash32(toUInt32OrDefault(x)) in %';
SELECT '-- a key that does not depend on the setting stays usable';
SELECT v FROM t_null_json WHERE JSON_VALUE(s, '$.a') = 'x' SETTINGS force_primary_key = 1;
SET cast_keep_nullable = 0;

SELECT '-- function_json_value_return_type_allow_nullable = 1: the row without the path is found';
SET function_json_value_return_type_allow_nullable = 1;
SELECT v FROM t_null_json WHERE JSON_VALUE(s, '$.a') IS NULL;
SELECT v FROM t_null_json WHERE JSON_VALUE(s, '$.a') IS NULL SETTINGS force_primary_key = 1; -- { serverError INDEX_NOT_USED }
SELECT v FROM t_null_pk WHERE toUInt32OrDefault(x) = 5 SETTINGS force_primary_key = 1;
SET function_json_value_return_type_allow_nullable = 0;

SELECT '-- least_greatest_legacy_null_behavior = 1: the same type, but a NULL argument makes the result NULL';
SELECT v FROM t_null_greatest WHERE greatest(x, y) = 1 SETTINGS force_primary_key = 1;
SELECT count() FROM (EXPLAIN SELECT min(greatest(x, y)), max(greatest(x, y)) FROM t_null_greatest SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%_minmax_count_projection%';
SET least_greatest_legacy_null_behavior = 1;
SELECT v FROM t_null_greatest WHERE greatest(x, y) IS NULL SETTINGS use_query_condition_cache = 0;
SELECT v FROM t_null_greatest WHERE greatest(x, y) IS NULL SETTINGS force_primary_key = 1; -- { serverError INDEX_NOT_USED }
SELECT count() FROM (EXPLAIN SELECT min(greatest(x, y)), max(greatest(x, y)) FROM t_null_greatest SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%_minmax_count_projection%';
SELECT min(greatest(x, y)), max(greatest(x, y)) FROM t_null_greatest SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1;
SELECT ifNull(toString(greatest(x, y)), 'NULL') FROM t_null_greatest ORDER BY greatest(x, y) SETTINGS optimize_read_in_order = 1;
SELECT '-- arguments that cannot be NULL keep the index usable';
SELECT v FROM t_null_greatest WHERE greatest(a, v) = 7 SETTINGS force_data_skipping_indices = 'i_a', use_query_condition_cache = 0;
SET least_greatest_legacy_null_behavior = 0;

SELECT '-- use_variant_as_common_type = 0: the session cannot resolve the key, a query that does not read it keeps the implicit projection';
SELECT count() FROM (EXPLAIN SELECT p, count() FROM t_variant_key GROUP BY p SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%_minmax_count_projection%';
SET use_variant_as_common_type = 0;
SELECT p, count() FROM t_variant_key GROUP BY p ORDER BY p SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1;
SELECT count() FROM t_variant_key WHERE p = 1 SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1;
SELECT count() FROM (EXPLAIN SELECT p, count() FROM t_variant_key GROUP BY p SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%_minmax_count_projection%';
SELECT min(toString(if(c, d, f))) FROM t_variant_key; -- { serverError NO_COMMON_TYPE }
SET use_variant_as_common_type = 1;

SELECT '-- function_concat_appends_elements_to_arrays_and_tuples = 0: an array argument is converted to a string with the others';
SELECT v FROM t_concat_key WHERE length(concat(a, b)) = 2 SETTINGS force_primary_key = 1;
SELECT v FROM t_concat_dynamic WHERE length(concat(d, b)) = 5 SETTINGS force_primary_key = 1;
SELECT count() FROM (EXPLAIN SELECT min(length(concat(a, b))), max(length(concat(a, b))) FROM t_concat_key SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%_minmax_count_projection%';
SET function_concat_appends_elements_to_arrays_and_tuples = 0;
SELECT v FROM t_concat_key WHERE length(concat(a, b)) = 4 SETTINGS use_query_condition_cache = 0;
SELECT v FROM t_concat_key WHERE length(concat(a, b)) = 4 SETTINGS force_primary_key = 1; -- { serverError INDEX_NOT_USED }
SELECT v FROM t_concat_key WHERE length(concat(a, b)) = 4 SETTINGS use_primary_key = 0, use_query_condition_cache = 0;
SELECT v FROM t_concat_key WHERE length(concat(a, b)) = 4 SETTINGS force_data_skipping_indices = 'i_c'; -- { serverError INDEX_NOT_USED }
SELECT count() FROM (EXPLAIN SELECT min(length(concat(a, b))), max(length(concat(a, b))) FROM t_concat_key SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%_minmax_count_projection%';
SELECT min(length(concat(a, b))), max(length(concat(a, b))) FROM t_concat_key SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1;
SELECT '-- a concat over strings does not depend on the setting';
SELECT v FROM t_concat_key WHERE concat(toString(v), 'x') = '1x' SETTINGS force_data_skipping_indices = 'i_s', use_query_condition_cache = 0;
SELECT '-- a leading Dynamic argument: the same type, another value';
SELECT v FROM t_concat_dynamic WHERE length(concat(d, b)) = 4 SETTINGS use_query_condition_cache = 0;
SELECT v FROM t_concat_dynamic WHERE length(concat(d, b)) = 4 SETTINGS force_primary_key = 1; -- { serverError INDEX_NOT_USED }
SELECT min(length(concat(d, b))), max(length(concat(d, b))) FROM t_concat_dynamic SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1;
SET function_concat_appends_elements_to_arrays_and_tuples = 1;

SELECT '-- a function over Dynamic or Variant: the adaptor returns the same type in both sessions, but not the same value';
SELECT v FROM t_json_dynamic WHERE JSON_VALUE(s, '$.a') = 'x' SETTINGS force_primary_key = 1;
SELECT v FROM t_json_dynamic WHERE JSON_VALUE(s, '$.a') = 'x' SETTINGS use_primary_key = 0, force_data_skipping_indices = 'i_j', use_query_condition_cache = 0;
SELECT count() FROM (EXPLAIN SELECT min(JSON_VALUE(s, '$.a')), max(JSON_VALUE(s, '$.a')) FROM t_json_dynamic SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%_minmax_count_projection%';
SELECT v FROM t_json_variant WHERE JSON_VALUE(s, '$.a') = 'x' SETTINGS force_primary_key = 1;
SELECT v FROM t_count_dynamic WHERE dynamicType(arrayCount(a)) = 'UInt64' SETTINGS force_primary_key = 1;
SET function_json_value_return_type_allow_nullable = 1;
SELECT groupArray(v) FROM t_json_dynamic WHERE JSON_VALUE(s, '$.a') IS NULL SETTINGS use_query_condition_cache = 0;
SELECT v FROM t_json_dynamic WHERE JSON_VALUE(s, '$.a') IS NULL SETTINGS force_primary_key = 1; -- { serverError INDEX_NOT_USED }
SELECT v FROM t_json_dynamic WHERE JSON_VALUE(s, '$.a') IS NULL SETTINGS force_data_skipping_indices = 'i_j'; -- { serverError INDEX_NOT_USED }
SELECT count() FROM (EXPLAIN SELECT min(JSON_VALUE(s, '$.a')), max(JSON_VALUE(s, '$.a')) FROM t_json_dynamic SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%_minmax_count_projection%';
SELECT min(JSON_VALUE(s, '$.a')), max(JSON_VALUE(s, '$.a')) FROM t_json_dynamic SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1;
SELECT groupArray(v) FROM t_json_variant WHERE JSON_VALUE(s, '$.a') IS NULL SETTINGS use_query_condition_cache = 0;
SELECT v FROM t_json_variant WHERE JSON_VALUE(s, '$.a') IS NULL SETTINGS force_primary_key = 1; -- { serverError INDEX_NOT_USED }
SET function_json_value_return_type_allow_nullable = 0;
SET array_count_legacy_uint32_result = 1;
SELECT v FROM t_count_dynamic WHERE dynamicType(arrayCount(a)) = 'UInt32' SETTINGS use_query_condition_cache = 0;
SELECT v FROM t_count_dynamic WHERE dynamicType(arrayCount(a)) = 'UInt32' SETTINGS force_primary_key = 1; -- { serverError INDEX_NOT_USED }
SET array_count_legacy_uint32_result = 0;

SELECT '-- to_start_of_interval_preserves_argument_type = 0: the same type, but the start of the day before the epoch is not clamped';
SELECT count() FROM (EXPLAIN SELECT min(toStartOfInterval(ts, INTERVAL 1 DAY)), max(toStartOfInterval(ts, INTERVAL 1 DAY)) FROM t_interval_key SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%_minmax_count_projection%';
SELECT v FROM t_interval_key WHERE toStartOfInterval(ts, INTERVAL 1 DAY) = toDateTime(0, 'America/New_York') SETTINGS force_primary_key = 1, analyze_index_match_key_by_structure = 1;
SELECT count() FROM (EXPLAIN indexes = 1 SELECT v FROM t_interval_partition WHERE toStartOfInterval(ts, INTERVAL 1 DAY) = toDateTime(18000, 'America/New_York') AND v = 1
    SETTINGS use_constant_folding_in_index_analysis = 1, use_partition_pruning = 0, enable_parallel_replicas = 0) WHERE explain LIKE '%Granules: 0/1%';
SET to_start_of_interval_preserves_argument_type = 0;
SELECT count() FROM (EXPLAIN SELECT min(toStartOfInterval(ts, INTERVAL 1 DAY)), max(toStartOfInterval(ts, INTERVAL 1 DAY)) FROM t_interval_key SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%_minmax_count_projection%';
SELECT toUInt32(min(toStartOfInterval(ts, INTERVAL 1 DAY))), toUInt32(max(toStartOfInterval(ts, INTERVAL 1 DAY))) FROM t_interval_key SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1;
SELECT v FROM t_interval_key WHERE toStartOfInterval(ts, INTERVAL 1 DAY) = toDateTime(18000, 'America/New_York') SETTINGS use_query_condition_cache = 0, analyze_index_match_key_by_structure = 1;
SELECT v FROM t_interval_key WHERE toStartOfInterval(ts, INTERVAL 1 DAY) = toDateTime(18000, 'America/New_York') SETTINGS force_primary_key = 1; -- { serverError INDEX_NOT_USED }
SELECT v FROM t_interval_partition WHERE toStartOfInterval(ts, INTERVAL 1 DAY) = toDateTime(18000, 'America/New_York') AND v = 1
SETTINGS use_constant_folding_in_index_analysis = 1, use_query_condition_cache = 0;
SET to_start_of_interval_preserves_argument_type = 1;

SELECT '-- equal values are in different partitions and key ranges when the session computes the key differently';
-- A limit on `GROUP BY` or on sorting (`tests/config/users.d/limits.yaml` sets both) turns off the independent aggregation and windows.
SET max_rows_to_group_by = 0, max_rows_to_sort = 0, max_bytes_to_sort = 0;
SET max_threads = 4, enable_parallel_replicas = 0, optimize_use_implicit_projections = 0,
    allow_aggregate_partitions_independently = 1, allow_distinct_partitions_independently = 1,
    allow_limit_by_partitions_independently = 1, allow_window_partitions_independently = 1,
    force_aggregate_partitions_independently = 1, force_distinct_partitions_independently = 1, force_window_partitions_independently = 1,
    join_algorithm = 'hash', max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0, enable_join_runtime_filters = 0,
    query_plan_join_shard_by_pk_ranges = 1;
SELECT count() FROM (EXPLAIN actions = 1 SELECT least(a, b) AS k, count() FROM t_least_partition GROUP BY k) WHERE explain LIKE '%Skip merging: 1%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT DISTINCT least(a, b) FROM t_least_partition) WHERE explain LIKE '%Skip stream merging: 1%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT DISTINCT least(a, b) FROM (SELECT a, b FROM t_least_partition LIMIT 1 BY a, b)) WHERE explain LIKE '%Skip stream merging: 1%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT least(a, b) AS k FROM t_least_partition LIMIT 1 BY k) WHERE explain LIKE '%Skip stream merging: 1%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT DISTINCT count() OVER (PARTITION BY least(a, b)) FROM t_least_partition) WHERE explain LIKE '%Skip scatter by partition: 1%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM t_least_partition AS l JOIN t_least_partition AS r ON ifNull(least(l.a, l.b), 100) = ifNull(least(r.a, r.b), 100)) WHERE explain LIKE '%Sharding: %';
SET least_greatest_legacy_null_behavior = 1;
SELECT least(a, b) AS k, count() FROM t_least_partition GROUP BY k;
SELECT DISTINCT least(a, b) FROM t_least_partition;
SELECT DISTINCT least(a, b) FROM (SELECT a, b FROM t_least_partition LIMIT 1 BY a, b);
SELECT least(a, b) AS k FROM t_least_partition LIMIT 1 BY k;
SELECT DISTINCT count() OVER (PARTITION BY least(a, b)) FROM t_least_partition;
SELECT count() FROM t_least_partition AS l JOIN t_least_partition AS r ON ifNull(least(l.a, l.b), 100) = ifNull(least(r.a, r.b), 100);
SELECT '-- the columns of the key still determine the partition';
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM t_least_partition GROUP BY a, b) WHERE explain LIKE '%Skip merging: 1%';
SET least_greatest_legacy_null_behavior = 0;

DROP TABLE t_null_plain;
DROP TABLE t_null_pk;
DROP TABLE t_null_minmax;
DROP TABLE t_null_set;
DROP TABLE t_null_json;
DROP TABLE t_null_sample;
DROP TABLE t_null_sample_prune;
DROP TABLE t_null_greatest;
DROP TABLE t_variant_key;
DROP TABLE t_concat_key;
DROP TABLE t_concat_dynamic;
DROP TABLE t_json_dynamic;
DROP TABLE t_json_variant;
DROP TABLE t_count_dynamic;
DROP TABLE t_interval_key;
DROP TABLE t_interval_partition;
DROP TABLE t_least_partition;
