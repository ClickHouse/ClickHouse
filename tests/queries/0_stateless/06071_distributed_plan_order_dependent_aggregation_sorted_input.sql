-- make_distributed_plan keeps an order-dependent aggregation over sorted input on one stream:
-- a distributed aggregation merges its partial states in any order.
-- https://github.com/ClickHouse/ClickHouse/issues/139465

SET enable_parallel_replicas = 0;
SET make_distributed_plan = 1, distributed_plan_execute_locally = 1, max_rows_to_group_by = 0;
SET distributed_plan_default_shuffle_join_bucket_count = 3, distributed_plan_default_reader_bucket_count = 3;
SET distributed_plan_max_rows_to_broadcast = 1000000000, enable_join_runtime_filters = 0;

SELECT '-- rejected';
SELECT groupArray(number) FROM (SELECT number FROM numbers(10) ORDER BY number)
SETTINGS distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }
SELECT k, anyLast(v) FROM (SELECT toUInt8(number % 3) AS k, toUInt32(number) AS v FROM numbers(10) ORDER BY number) GROUP BY k
SETTINGS distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }
SELECT sum(toFloat64(number)) FROM (SELECT number FROM numbers(10) ORDER BY number)
SETTINGS distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }
SELECT groupArray(number) FROM (SELECT number FROM numbers(10) ORDER BY number LIMIT 5) WHERE number > 1
SETTINGS distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }
SELECT groupArray(x) FROM (SELECT DISTINCT number % 5 AS x FROM numbers(10) ORDER BY x)
SETTINGS distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }
SELECT groupArray(number) FROM (SELECT number FROM numbers(10) ORDER BY number LIMIT 1 BY number % 3)
SETTINGS distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }
SELECT groupArray(number) FROM (SELECT number FROM numbers(10) ORDER BY number LIMIT -1 BY number % 3)
SETTINGS distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }
SELECT groupArray(number) FROM (SELECT number FROM numbers(10) ORDER BY number LIMIT 3 AFTER number >= 3)
SETTINGS distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }
SELECT groupArray(x) FROM (SELECT toUInt8(number * 2) AS x FROM numbers(5) ORDER BY x WITH FILL)
SETTINGS distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }
SELECT groupArray(number) FROM (SELECT number FROM numbers(10) WHERE number IN (SELECT number FROM numbers(5)) ORDER BY number)
SETTINGS distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }
SELECT groupArray(x) FROM (SELECT number FROM numbers(5) ORDER BY number) ARRAY JOIN [number, number] AS x
SETTINGS distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }

SELECT '-- runs locally and keeps the order';
SELECT groupArray(number) = range(1000), anyLast(number)
FROM (SELECT number FROM numbers(1000) ORDER BY number)
SETTINGS max_block_size = 100, max_threads = 1;
SELECT k, any(v), anyLast(v), deltaSum(v)
FROM (SELECT toUInt8(number % 3) AS k, toUInt32(number) AS v FROM numbers(1000) ORDER BY number)
GROUP BY k ORDER BY k
SETTINGS max_block_size = 100, max_threads = 1;

SELECT '-- still distributed';
SELECT sum(number) FROM (SELECT number FROM numbers(1000) ORDER BY number)
SETTINGS distributed_plan_fallback_to_local_execution = 0;
SELECT number % 3 AS k, length(groupArray(number)) FROM numbers(1000) GROUP BY k ORDER BY k
SETTINGS distributed_plan_fallback_to_local_execution = 0;
SELECT arraySort(groupArray(c)) FROM (SELECT k, count() AS c FROM (SELECT number % 3 AS k FROM numbers(1000) ORDER BY number) GROUP BY k)
SETTINGS distributed_plan_fallback_to_local_execution = 0;
