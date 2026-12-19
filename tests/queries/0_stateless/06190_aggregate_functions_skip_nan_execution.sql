-- `aggregate_functions_skip_nan` in different ways to execute an aggregation: compiled aggregate functions,
-- queries on remote servers (as a query and as a serialized query plan), sparse columns, different aggregation methods:
-- https://github.com/ClickHouse/ClickHouse/issues/141658

DROP TABLE IF EXISTS t_skip_nan_exec;

-- Most of the values of `s` are zeros and most of the values of `sn` are NULL, so these columns are sparse.
CREATE TABLE t_skip_nan_exec
(
    id UInt32,
    k UInt8,
    x Float64,
    n Nullable(Float64),
    s Float64,
    sn Nullable(Float64)
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 8192, ratio_of_defaults_for_sparse_serialization = 0.5,
    serialization_info_version = 'with_types', nullable_serialization_version = 'allow_sparse';

-- Every fifth value of `x` is NaN, every seventh value of `n` is NULL,
-- and `s` and `sn` have a value in about one row of ten, and it is NaN in a half of these rows.
INSERT INTO t_skip_nan_exec SELECT
    number,
    number % 3,
    if(number % 5 = 0, nan, number),
    if(number % 7 = 0, NULL, if(number % 5 = 0, nan, number)),
    multiIf(cityHash64(number) % 20 = 0, nan, cityHash64(number) % 20 = 1, number, 0),
    multiIf(cityHash64(number) % 20 = 2, nan, cityHash64(number) % 20 = 3, number, NULL)
FROM numbers(1000);

SELECT column, serialization_kind FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_skip_nan_exec' AND active AND column IN ('x', 's', 'sn') ORDER BY column;

SELECT '-- the expected results, calculated with conditions instead of the setting';
SELECT k, sumIf(x, NOT isNaN(x)), countIf(NOT isNaN(x)), maxIf(x, NOT isNaN(x)), minIf(x, NOT isNaN(x)), avgIf(x, NOT isNaN(x)),
    sumIf(n, NOT isNaN(n)), countIf(n, NOT isNaN(n)), maxIf(n, NOT isNaN(n)),
    sumIf(s, NOT isNaN(s)), countIf(NOT isNaN(s)), sumIf(sn, NOT isNaN(sn)), countIf(sn, NOT isNaN(sn)), uniqExactIf(x, NOT isNaN(x))
FROM t_skip_nan_exec GROUP BY k ORDER BY k;
SELECT sumIf(x, NOT isNaN(x)), countIf(NOT isNaN(x)), maxIf(x, NOT isNaN(x)), minIf(x, NOT isNaN(x)), avgIf(x, NOT isNaN(x)),
    sumIf(n, NOT isNaN(n)), countIf(n, NOT isNaN(n)), maxIf(n, NOT isNaN(n)),
    sumIf(s, NOT isNaN(s)), countIf(NOT isNaN(s)), sumIf(sn, NOT isNaN(sn)), countIf(sn, NOT isNaN(sn)), uniqExactIf(x, NOT isNaN(x))
FROM t_skip_nan_exec;

SET aggregate_functions_skip_nan = 1;

SELECT '-- keys of different types';
SELECT k, sum(x), count(x), max(x), min(x), avg(x), sum(n), count(n), max(n), sum(s), count(s), sum(sn), count(sn), uniqExact(x)
FROM t_skip_nan_exec GROUP BY k ORDER BY k;
SELECT toUInt64(k) AS key, sum(x), count(x), max(x), min(x), avg(x), sum(n), count(n), max(n), sum(s), count(s), sum(sn), count(sn), uniqExact(x)
FROM t_skip_nan_exec GROUP BY key ORDER BY key;
SELECT toString(k) AS key, sum(x), count(x), max(x), min(x), avg(x), sum(n), count(n), max(n), sum(s), count(s), sum(sn), count(sn), uniqExact(x)
FROM t_skip_nan_exec GROUP BY key ORDER BY key;
SELECT sum(x), count(x), max(x), min(x), avg(x), sum(n), count(n), max(n), sum(s), count(s), sum(sn), count(sn), uniqExact(x)
FROM t_skip_nan_exec;

SELECT '-- compiled aggregate functions';
SELECT k, sum(x), count(x), max(x), min(x), avg(x), sum(n), count(n), max(n), sum(s), count(s), sum(sn), count(sn)
FROM t_skip_nan_exec GROUP BY k ORDER BY k SETTINGS compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0;
SELECT toUInt64(k) AS key, sum(x), count(x), max(x), min(x), avg(x), sum(n), count(n), max(n), sum(s), count(s), sum(sn), count(sn)
FROM t_skip_nan_exec GROUP BY key ORDER BY key SETTINGS compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0;
-- The same function with and without the setting is compiled to different code, and the code is cached.
-- The function has the same signature in both cases (`count(x)` would not: without the setting it is `count()`),
-- and its result does not depend on the order of rows.
SELECT toUInt64(id % 2) AS key, sum(x) FROM t_skip_nan_exec GROUP BY key ORDER BY key
SETTINGS compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0, aggregate_functions_skip_nan = 0;
SELECT toUInt64(id % 2) AS key, sum(x) FROM t_skip_nan_exec GROUP BY key ORDER BY key
SETTINGS compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0;
SELECT toUInt64(id % 2) AS key, sum(x) FROM t_skip_nan_exec GROUP BY key ORDER BY key
SETTINGS compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0, aggregate_functions_skip_nan = 0;

SELECT '-- aggregation methods';
SELECT sum(sum_x), sum(count_x), count() FROM (SELECT id AS key, sum(x) AS sum_x, count(x) AS count_x FROM t_skip_nan_exec GROUP BY key
    SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1);
SELECT sum(sum_x), sum(count_x), count() FROM (SELECT id AS key, sum(x) AS sum_x, count(x) AS count_x FROM t_skip_nan_exec GROUP BY key
    SETTINGS optimize_aggregation_in_order = 1);
SELECT sum(sum_x), sum(count_x), count() FROM (SELECT toString(id % 10) AS key, sum(x) AS sum_x, count(x) AS count_x FROM t_skip_nan_exec GROUP BY key
    SETTINGS max_bytes_before_external_group_by = 1, max_bytes_ratio_before_external_group_by = 0);
SELECT k, sum(x), count(x), sum(s), count(s), sum(sn), count(sn) FROM t_skip_nan_exec GROUP BY k ORDER BY k SETTINGS max_block_size = 7, max_threads = 1;
SELECT sum(x), count(x), max(x), sum(s), count(s), sum(sn), count(sn), uniqExact(x), uniq(x) FROM t_skip_nan_exec SETTINGS max_block_size = 7;

SELECT '-- remote servers: the expected results';
SELECT k, sumIf(x, NOT isNaN(x)), countIf(NOT isNaN(x)), maxIf(x, NOT isNaN(x)), sumIf(n, NOT isNaN(n)), countIf(n, NOT isNaN(n)), uniqExactIf(x, NOT isNaN(x))
FROM remote('127.0.0.{1,2}', currentDatabase(), t_skip_nan_exec) GROUP BY k ORDER BY k SETTINGS aggregate_functions_skip_nan = 0;

SELECT '-- remote servers: a query';
SELECT k, sum(x), count(x), max(x), sum(n), count(n), uniqExact(x) FROM remote('127.0.0.{1,2}', currentDatabase(), t_skip_nan_exec)
GROUP BY k ORDER BY k SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0;
SELECT sum(x), count(x), count(), uniqExact(x) FROM remote('127.0.0.{1,2}', currentDatabase(), t_skip_nan_exec)
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0;

SELECT '-- remote servers: a query plan';
SELECT k, sum(x), count(x), max(x), sum(n), count(n), uniqExact(x) FROM remote('127.0.0.{1,2}', currentDatabase(), t_skip_nan_exec)
GROUP BY k ORDER BY k SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 1;
SELECT sum(x), count(x), count(), uniqExact(x) FROM remote('127.0.0.{1,2}', currentDatabase(), t_skip_nan_exec)
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 1;
SELECT sum(x), count(x), count() FROM remote('127.0.0.{1,2}', currentDatabase(), t_skip_nan_exec)
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 1, aggregate_functions_skip_nan = 0;

SELECT '-- remote servers: window functions';
SELECT id, x, sum(x) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS s, count(x) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS c
FROM remote('127.0.0.2', currentDatabase(), t_skip_nan_exec) WHERE id < 8 ORDER BY id SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0;
SELECT id, x, sum(x) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS s, count(x) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS c
FROM remote('127.0.0.2', currentDatabase(), t_skip_nan_exec) WHERE id < 8 ORDER BY id SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 1;

DROP TABLE t_skip_nan_exec;
