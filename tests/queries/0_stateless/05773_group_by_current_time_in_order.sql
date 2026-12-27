-- `GROUP BY` the current time computed for every block uses aggregation in order and emits every group as soon as the time changes.

SET optimize_aggregation_in_order_by_current_time = 1;
-- The aggregation in order is not used with other keys if the external aggregation or `max_rows_to_group_by` is enabled
-- (the test configuration sets the latter), see below.
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0, max_rows_to_group_by = 0;

SELECT '-- plain';
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN actions = 1 SELECT nowInBlock() AS t, count() FROM numbers(10) GROUP BY t)
WHERE explain ILIKE '%Order:%' OR explain ILIKE '%Flush on order key change%';

SELECT '-- monotonic function';
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN actions = 1 SELECT toStartOfMinute(nowInBlock()) AS t, count() FROM numbers(10) GROUP BY t)
WHERE explain ILIKE '%Order:%';

SELECT '-- decreasing function';
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN actions = 1 SELECT -toInt64(nowInBlock()) AS t, count() FROM numbers(10) GROUP BY t SETTINGS optimize_injective_functions_in_group_by = 0)
WHERE explain ILIKE '%Order:%';

SELECT '-- nowInBlock64';
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN actions = 1 SELECT nowInBlock64(6, 'UTC') AS t, count() FROM numbers(10) GROUP BY t)
WHERE explain ILIKE '%Order:%';

SELECT '-- the time and other keys';
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN actions = 1 SELECT number % 3 AS k, toStartOfSecond(nowInBlock64()) AS t, count() FROM numbers(10) GROUP BY k, t)
WHERE explain ILIKE '%Order:%';

SELECT '-- the time from a subquery';
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN actions = 1 SELECT t, count() FROM (SELECT number, nowInBlock() AS t FROM numbers(10) WHERE number % 2) GROUP BY t)
WHERE explain ILIKE '%Order:%';

SELECT '-- not monotonic';
SELECT count() FROM (EXPLAIN actions = 1 SELECT toSecond(nowInBlock()) AS t, count() FROM numbers(10) GROUP BY t)
WHERE explain ILIKE '%Order:%';

SELECT '-- disabled';
SELECT count() FROM (EXPLAIN actions = 1 SELECT nowInBlock() AS t, count() FROM numbers(10) GROUP BY t SETTINGS optimize_aggregation_in_order_by_current_time = 0)
WHERE explain ILIKE '%Order:%';

SELECT '-- results';
SELECT sum(c), count() = uniqExact(t)
FROM (SELECT nowInBlock() AS t, count() AS c FROM numbers_mt(100) WHERE NOT ignore(sleepEachRow(0.02)) GROUP BY t)
SETTINGS max_block_size = 1, max_threads = 4;

SELECT sum(c), count() = uniqExact(k, t)
FROM (SELECT number % 3 AS k, nowInBlock() AS t, count() AS c FROM numbers_mt(100) WHERE NOT ignore(sleepEachRow(0.02)) GROUP BY k, t)
SETTINGS max_block_size = 1, max_threads = 4;

SELECT '-- infinite input';
-- These queries finish only if a group is emitted as soon as the time changes.
-- The limits on read rows are disabled, because the input is read for up to a second before the time changes.
SELECT count() FROM (SELECT nowInBlock() AS t, count() FROM system.numbers GROUP BY t LIMIT 1)
SETTINGS max_threads = 1, max_execution_time = 300, max_rows_to_read = 0, max_bytes_to_read = 0;
SELECT count() FROM (SELECT nowInBlock() AS t, count() FROM system.numbers_mt GROUP BY t LIMIT 1)
SETTINGS max_threads = 4, max_execution_time = 300, max_rows_to_read = 0, max_bytes_to_read = 0;
SELECT count() FROM (SELECT nowInBlock() AS t, number % 10 AS k, count() FROM system.numbers_mt GROUP BY t, k LIMIT 10)
SETTINGS max_threads = 4, max_execution_time = 300, max_rows_to_read = 0, max_bytes_to_read = 0;

SELECT '-- limits with other keys';
-- The groups of other keys are kept in a hash table that checks neither `max_rows_to_group_by` nor the threshold
-- of the external aggregation, so the aggregation in order is not used if they are set.
SELECT count() FROM (EXPLAIN actions = 1 SELECT nowInBlock() AS t, number AS k, count() FROM numbers(10) GROUP BY t, k SETTINGS max_rows_to_group_by = 1)
WHERE explain ILIKE '%Order:%';
SELECT count() FROM (SELECT nowInBlock() AS t, number, count() FROM numbers(10) GROUP BY t, number)
SETTINGS max_rows_to_group_by = 1, max_block_size = 1, max_threads = 1; -- { serverError TOO_MANY_ROWS }
-- With `group_by_overflow_mode = 'any'` any subset of the groups is a correct result.
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN actions = 1 SELECT nowInBlock() AS t, number AS k, count() FROM numbers(10) GROUP BY t, k SETTINGS max_rows_to_group_by = 1, group_by_overflow_mode = 'any')
WHERE explain ILIKE '%Order:%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT nowInBlock() AS t, number AS k, count() FROM numbers(10) GROUP BY t, k SETTINGS max_bytes_before_external_group_by = 10000000)
WHERE explain ILIKE '%Order:%';
-- Only the time as the key keeps a single group at a time.
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN actions = 1 SELECT nowInBlock() AS t, count() FROM numbers(10) GROUP BY t SETTINGS max_bytes_before_external_group_by = 10000000)
WHERE explain ILIKE '%Order:%';
-- The limit on the number of groups of a finite query is not bypassed with the time as the only key either.
SELECT count() FROM (EXPLAIN actions = 1 SELECT nowInBlock() AS t, count() FROM numbers(10) GROUP BY t SETTINGS max_rows_to_group_by = 1)
WHERE explain ILIKE '%Order:%';
SELECT count() FROM (SELECT nowInBlock64(9) AS t, count() FROM numbers(10) GROUP BY t)
SETTINGS max_rows_to_group_by = 1, max_block_size = 1, max_threads = 1; -- { serverError TOO_MANY_ROWS }
-- Building a distributed plan does not mark the aggregation as in order, because it would not be serializable.
SELECT count() FROM (SELECT nowInBlock() AS t, count() FROM numbers(1000) GROUP BY t)
SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1, distributed_plan_execute_locally = 1, distributed_plan_workers_num = 2;
SELECT count() FROM (SELECT nowInBlock64(6) AS t, count() FROM numbers(1000) GROUP BY t)
SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1, distributed_plan_execute_locally = 1, distributed_plan_workers_num = 2;
-- The order by the current time does not hold if the system clock is set back, so `ORDER BY` keeps the full sort.
SELECT count() FROM (EXPLAIN PIPELINE SELECT nowInBlock() AS t, number FROM numbers(10) ORDER BY t, number)
WHERE explain ILIKE '%FinishSortingTransform%';

SELECT '-- limits that mix the streams';
-- Negative and fractional `LIMIT` and `OFFSET` buffer the chunks of all streams and send them to any free output,
-- so the order by the current time, which holds only within every stream, does not survive them.
SELECT count() FROM (EXPLAIN actions = 1 SELECT t, count() FROM (SELECT nowInBlock() AS t FROM numbers_mt(100) LIMIT -10) GROUP BY t)
WHERE explain ILIKE '%Order:%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT t, count() FROM (SELECT nowInBlock() AS t FROM numbers_mt(100) LIMIT 0.5) GROUP BY t)
WHERE explain ILIKE '%Order:%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT t, count() FROM (SELECT nowInBlock() AS t FROM numbers_mt(100) OFFSET -1) GROUP BY t)
WHERE explain ILIKE '%Order:%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT t, count() FROM (SELECT nowInBlock() AS t FROM numbers_mt(100) OFFSET 0.5) GROUP BY t)
WHERE explain ILIKE '%Order:%';
-- A positive `LIMIT` keeps every stream separate.
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN actions = 1 SELECT t, count() FROM (SELECT nowInBlock() AS t FROM numbers_mt(100) LIMIT 10) GROUP BY t)
WHERE explain ILIKE '%Order:%';
-- A window without sorting (`OVER ()`) resizes the pipeline to a single stream, concatenating the streams in any order.
SELECT count() FROM (EXPLAIN actions = 1 SELECT t, count() FROM (SELECT t, row_number() OVER () AS rn FROM (SELECT nowInBlock() AS t FROM numbers_mt(100))) WHERE rn > 0 GROUP BY t SETTINGS query_plan_enable_multithreading_after_window_functions = 0)
WHERE explain ILIKE '%Order:%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT t, count() FROM (SELECT t, row_number() OVER () AS rn FROM (SELECT nowInBlock() AS t FROM numbers_mt(100))) WHERE rn > 0 GROUP BY t SETTINGS query_plan_enable_multithreading_after_window_functions = 1)
WHERE explain ILIKE '%Order:%';
-- The time computed after the window is ordered within every stream again.
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN actions = 1 SELECT nowInBlock() AS t, count() FROM (SELECT row_number() OVER () AS rn FROM numbers_mt(100)) WHERE rn > 0 GROUP BY t SETTINGS query_plan_enable_multithreading_after_window_functions = 0)
WHERE explain ILIKE '%Order:%';
