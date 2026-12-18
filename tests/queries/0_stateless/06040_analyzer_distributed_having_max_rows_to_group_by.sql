-- A `HAVING` conjunct on the aggregation keys is not moved to `WHERE` on the shards when `max_rows_to_group_by` is set
-- and the filter push-down of the query plan is disabled: the limit applies to all the keys of the shard aggregation,
-- and filtering them before aggregation would hide the overflow. With the filter push-down, a local query filters the
-- keys before aggregation too, so the conjunct is moved, and the limit sees the same keys as in a local query.

SET enable_analyzer = 1;

DROP TABLE IF EXISTS t_having_max_rows;
CREATE TABLE t_having_max_rows (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_having_max_rows VALUES (0), (1);

SELECT k, count()
FROM remote('127.0.0.{1,2}', currentDatabase(), t_having_max_rows)
GROUP BY k
HAVING k = 0
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0, query_plan_enable_optimizations = 0,
    max_rows_to_group_by = 1, group_by_overflow_mode = 'throw'; -- { serverError TOO_MANY_ROWS }

SELECT k, count()
FROM t_having_max_rows
GROUP BY k
HAVING k = 0
SETTINGS query_plan_enable_optimizations = 0, max_rows_to_group_by = 1, group_by_overflow_mode = 'throw'; -- { serverError TOO_MANY_ROWS }

SELECT k, count()
FROM remote('127.0.0.{1,2}', currentDatabase(), t_having_max_rows)
GROUP BY k
HAVING k = 0
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0, query_plan_enable_optimizations = 1, query_plan_filter_push_down = 1,
    max_rows_to_group_by = 1, group_by_overflow_mode = 'throw';

SELECT k, count()
FROM t_having_max_rows
GROUP BY k
HAVING k = 0
SETTINGS query_plan_enable_optimizations = 1, query_plan_filter_push_down = 1, max_rows_to_group_by = 1, group_by_overflow_mode = 'throw';

SELECT k, count()
FROM remote('127.0.0.{1,2}', currentDatabase(), t_having_max_rows)
GROUP BY k
HAVING k = 0
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0;

DROP TABLE t_having_max_rows;
