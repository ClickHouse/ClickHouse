-- `randConstant` has one value in the whole query, also with an argument and when several servers execute the query.

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

DROP TABLE IF EXISTS rand_constant_left;
DROP TABLE IF EXISTS rand_constant_right;
DROP ROW POLICY IF EXISTS rand_constant_policy ON rand_constant_right;

CREATE TABLE rand_constant_left (x UInt64, payload String) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 128, index_granularity_bytes = 10485760, auto_statistics_types = '';
CREATE TABLE rand_constant_right (y UInt64) ENGINE = MergeTree ORDER BY y SETTINGS index_granularity = 8192, index_granularity_bytes = 10485760, auto_statistics_types = '';
INSERT INTO rand_constant_left SELECT number, repeat('a', 100) FROM numbers(20480);
INSERT INTO rand_constant_right SELECT number FROM numbers(1024);

SELECT '-- two shards: one value, and other values for other arguments';
SELECT uniqExact(randConstant(y)), uniqExact(randConstant(toLowCardinality(toString(y)))), uniqExact(randConstant(toNullable(y))) FROM remote('127.0.0.{2,3}', currentDatabase(), rand_constant_right);
SELECT count() FROM (SELECT randConstant(y) AS k FROM remote('127.0.0.{2,3}', currentDatabase(), rand_constant_right) GROUP BY k);
SELECT uniqExact(tuple(randConstant(y), randConstant(y + 1), randConstant(y + 2))), any(randConstant(y) = randConstant(y + 1) AND randConstant(y) = randConstant(y + 2)) FROM remote('127.0.0.{2,3}', currentDatabase(), rand_constant_right);

SELECT '-- the argument still changes the number of rows';
SELECT count(), uniqExact(k) FROM (SELECT randConstant(arrayJoin([y, y + 1])) AS k FROM rand_constant_right);
SELECT count() FROM (SELECT randConstant(sum(y)) FROM rand_constant_right);

SET distributed_plan_execute_locally = 1, max_rows_to_group_by = 0;
SET param__internal_cascades_cluster_node_count = 4;
SET make_distributed_plan = 1, enable_cascades_optimizer = 1, distributed_plan_fallback_to_local_execution = 0;
SET query_plan_join_swap_table = 0, enable_join_runtime_filters = 0, query_plan_optimize_join_order_randomize = 0;
SET param__internal_join_table_stat_hints = '{"rand_constant_left": {"cardinality": 100000000}, "rand_constant_right": {"cardinality": 1024}}';

SELECT '-- a distributed plan: `PREWHERE`, a row policy, `WHERE`, a join condition, a parallel read';
SELECT groupUniqArray(matches), max(max_payload) = repeat('a', 100)
FROM
(
    SELECT y, count() AS matches, max(payload) AS max_payload
    FROM rand_constant_left JOIN (SELECT y FROM rand_constant_right PREWHERE randConstant(y) % 8 = y % 8) AS filtered ON x % 1024 = y
    GROUP BY y
);
CREATE ROW POLICY rand_constant_policy ON rand_constant_right USING randConstant(y) % 8 = y % 8 TO ALL;
SELECT groupUniqArray(matches), max(max_payload) = repeat('a', 100)
FROM
(
    SELECT y, count() AS matches, max(payload) AS max_payload
    FROM rand_constant_left JOIN rand_constant_right ON x % 1024 = y
    GROUP BY y
);
DROP ROW POLICY rand_constant_policy ON rand_constant_right;
SELECT groupUniqArray(matches), max(max_payload) = repeat('a', 100)
FROM
(
    SELECT y, count() AS matches, max(payload) AS max_payload
    FROM rand_constant_left JOIN (SELECT y FROM rand_constant_right WHERE randConstant(y) % 8 = y % 8) AS filtered ON x % 1024 = y
    GROUP BY y
)
SETTINGS optimize_move_to_prewhere = 0;
SELECT groupUniqArray(matches), max(max_payload) = repeat('a', 100)
FROM
(
    SELECT y, count() AS matches, max(payload) AS max_payload
    FROM rand_constant_left JOIN (
        SELECT a.y AS y FROM rand_constant_right AS a JOIN rand_constant_right AS b
        ON a.y = b.y AND randConstant(a.y + b.y) % 7 = (a.y + b.y) % 7
    ) AS joined ON x % 1024 = y
    GROUP BY y
);
SELECT uniqExact(randConstant(x)), max(payload) = repeat('a', 100) FROM rand_constant_left;
SELECT uniqExact(randConstant(toLowCardinality(toString(x)))), uniqExact(randConstant(toNullable(x))), max(payload) = repeat('a', 100) FROM rand_constant_left;

DROP TABLE rand_constant_left;
DROP TABLE rand_constant_right;
