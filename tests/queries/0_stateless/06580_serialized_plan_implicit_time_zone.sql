-- A query plan that is sent to another server or task keeps the time zone of a `DateTime` without an explicit one: a table
-- column has the time zone of the server, and an expression has `session_timezone`.

DROP TABLE IF EXISTS t_plan_time_zone;

SET session_timezone = '';
SET max_rows_to_group_by = 0; -- a distributed aggregation does not support it

CREATE TABLE t_plan_time_zone
(
    k UInt32,
    day Date,
    d DateTime,
    d64 DateTime64(3),
    a Array(DateTime64(3)),
    t Tuple(x DateTime, y Array(Nullable(DateTime))),
    m Map(String, DateTime),
    g AggregateFunction(max, DateTime),
    s SimpleAggregateFunction(max, DateTime)
)
ENGINE = MergeTree ORDER BY k
SETTINGS auto_statistics_types = ''; -- measured statistics have priority over the hints below

-- Every `DateTime` is a midnight of the server.
INSERT INTO t_plan_time_zone
SELECT number, toDate('2023-06-01') + number AS day, toDateTime(day) AS d, d, [d], (d, [d]), map('k', d), initializeAggregation('maxState', d), d
FROM numbers(50);

SET session_timezone = 'Asia/Tokyo';
SET enable_parallel_replicas = 0;

SELECT 'remote shard';
SELECT max(toHour(a[1])), max(toHour(t.y[1])), max(toHour(m['k'])), max(toHour(finalizeAggregation(g))), max(toHour(identity(s))), max(toHour(if(k % 2, d, d64))),
    max(toHour(toDateTime(1685577600 + 86400 * k)))
FROM remote('127.0.0.1', currentDatabase(), t_plan_time_zone)
SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0;

SELECT 'parallel replicas';
SELECT max(toHour(a[1])), max(toHour(t.y[1])), max(toHour(m['k'])), max(toHour(finalizeAggregation(g))), max(toHour(identity(s))), max(toHour(if(k % 2, d, d64))),
    max(toHour(toDateTime(1685577600 + 86400 * k)))
FROM t_plan_time_zone
SETTINGS enable_parallel_replicas = 2, max_parallel_replicas = 2, parallel_replicas_plan_based = 1, parallel_replicas_local_plan = 0,
    automatic_parallel_replicas_mode = 0, parallel_replicas_for_non_replicated_merge_tree = 1,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_two_replicas';

SET make_distributed_plan = 1, distributed_plan_execute_locally = 1;

SELECT 'distributed plan';
SELECT max(toHour(a[1])), max(toHour(t.y[1])), max(toHour(m['k'])), max(toHour(finalizeAggregation(g))), max(toHour(identity(s))), max(toHour(if(k % 2, d, d64))),
    max(toHour(toDateTime(1685577600 + 86400 * k)))
FROM t_plan_time_zone;

SELECT 'a column after an exchange';
SELECT toHour(d) FROM t_plan_time_zone ORDER BY d LIMIT 1;

SELECT 'a cast to the type of the other branch';
SELECT max(toHour(x[1])) FROM (SELECT [day] AS x FROM t_plan_time_zone UNION ALL SELECT [d] FROM t_plan_time_zone);

SELECT 'a shuffle by keys of different types';
SELECT count() FROM t_plan_time_zone AS l JOIN t_plan_time_zone AS r ON l.day = r.d SETTINGS distributed_plan_max_rows_to_broadcast = 0;

-- The hints and the weights make the optimizer choose a shuffle join for this small table.
SET enable_cascades_optimizer = 1, param__internal_cascades_cluster_node_count = 4;
SET param__internal_cascades_cost_config = '{"network_weight":0.01,"sequential_weight":1}';
SET param__internal_join_table_stat_hints = '{"t_plan_time_zone": {"cardinality": 1000000000, "avg_row_bytes": 8, "distinct_keys": {"day": 1000000000, "d": 1000000000}}}';
SET enable_join_runtime_filters = 0, query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;

SELECT 'a shuffle of the Cascades optimizer by keys of different types';
SELECT count() FROM (EXPLAIN SELECT count() FROM t_plan_time_zone AS l FULL JOIN t_plan_time_zone AS r ON l.day = r.d)
WHERE explain LIKE '%ShuffleExchange%';
-- Each row has one match. A row in a wrong bucket has none, and then both sides are in the result.
SELECT count() FROM t_plan_time_zone AS l FULL JOIN t_plan_time_zone AS r ON l.day = r.d SETTINGS distributed_plan_fallback_to_local_execution = 0;

DROP TABLE t_plan_time_zone;
