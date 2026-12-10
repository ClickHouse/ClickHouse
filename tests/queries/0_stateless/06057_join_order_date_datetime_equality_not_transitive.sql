-- A `Date` equals a `DateTime` at midnight of the date in the time zone of the `DateTime`.
-- So for a `Date` x and `DateTime` y, z in two time zones, `x = y AND y = z` does not imply `x = z`.
-- Join reordering must not derive `x = z` when it joins the first and the third table first.

SET enable_analyzer = 1;
SET query_plan_optimize_join_order_limit = 10, query_plan_optimize_join_order_randomize = 0, query_plan_join_swap_table = 'auto',
    enable_join_transitive_predicates = 1, use_statistics = 0, use_hash_table_stats_for_join_reordering = 0,
    enable_join_runtime_filters = 0, enable_parallel_replicas = 0, explain_query_plan_default = 'legacy';

CREATE TABLE t_date (k UInt64, x Date) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_utc (k UInt64, y DateTime('UTC')) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_tokyo (k UInt64, z DateTime('Asia/Tokyo')) ENGINE = MergeTree ORDER BY k;

-- For k = 1, `x = y` and `y = z` hold, `x = z` does not: the `Date` is midnight in UTC, not in Tokyo.
-- For k = 2, `x = y` holds, `y = z` does not.
INSERT INTO t_date VALUES (1, '2024-01-01'), (2, '2024-01-01');
INSERT INTO t_utc VALUES (1, toDateTime('2024-01-01 00:00:00', 'UTC')), (2, toDateTime('2024-01-01 00:00:00', 'UTC'));
INSERT INTO t_tokyo VALUES (1, toDateTime('2024-01-01 00:00:00', 'UTC')), (2, toDateTime('2024-01-01 00:00:01', 'UTC'));

-- With these row counts the two small tables are joined first, on `k`: a join with `t_utc` gives a million rows per key.
SET param__internal_join_table_stat_hints = '{"t_date": {"cardinality": 10, "distinct_keys": {"k": 10}}, "t_utc": {"cardinality": 100000000, "distinct_keys": {"k": 100}}, "t_tokyo": {"cardinality": 10, "distinct_keys": {"k": 10}}}';

SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT t_date.k FROM t_date
    JOIN t_utc ON t_date.k = t_utc.k AND t_date.x = t_utc.y
    JOIN t_tokyo ON t_utc.k = t_tokyo.k AND t_utc.y = t_tokyo.z)
WHERE explain LIKE '%Join: %';

SELECT t_date.k FROM t_date
JOIN t_utc ON t_date.k = t_utc.k AND t_date.x = t_utc.y
JOIN t_tokyo ON t_utc.k = t_tokyo.k AND t_utc.y = t_tokyo.z
ORDER BY ALL;

SELECT t_date.k FROM t_date
JOIN t_utc ON t_date.k = t_utc.k AND t_date.x = t_utc.y
JOIN t_tokyo ON t_utc.k = t_tokyo.k AND t_utc.y = t_tokyo.z
ORDER BY ALL
SETTINGS query_plan_join_order_use_interesting_orders = 0;

SELECT t_date.k FROM t_date
JOIN t_utc ON t_date.k = t_utc.k AND t_date.x = t_utc.y
JOIN t_tokyo ON t_utc.k = t_tokyo.k AND t_utc.y = t_tokyo.z
ORDER BY ALL
SETTINGS query_plan_optimize_join_order_algorithm = 'greedy';

-- Only the dates and times connect the tables: the first and the third table have no condition in common.
SELECT t_date.k, t_tokyo.k FROM t_date
JOIN t_utc ON t_date.x = t_utc.y
JOIN t_tokyo ON t_utc.y = t_tokyo.z
ORDER BY ALL;
