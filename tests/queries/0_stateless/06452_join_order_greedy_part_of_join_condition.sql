-- Without column statistics an equi-join is estimated at its larger input. The greedy join order algorithm then
-- preferred to join the two smaller tables `q2` and `q3` by `c2` alone, a part of the condition of the second join
-- with 3 distinct values, and joined the result of 140 thousand rows with `x`. A join by a part of a key is now
-- estimated as if the part had the square root of the distinct values of the whole key.
-- Each case prints the joins of the plan.

SET explain_query_plan_default = 'pretty'; -- the asserted lines are part of this format
SET query_plan_optimize_join_order_limit = 10;
SET query_plan_optimize_join_order_algorithm = 'greedy';
SET query_plan_optimize_join_order_randomize = 0;
SET query_plan_join_swap_table = 'auto';
SET use_hash_table_stats_for_join_reordering = 0;
SET collect_hash_table_stats_during_joins = 0;
SET enable_join_runtime_filters = 0;
SET enable_parallel_replicas = 0;
SET automatic_parallel_replicas_mode = 0;
SET use_statistics = 0;
SET enable_analyzer = 1;
-- Pin the settings randomized in CI that change the join graph or the plan shape (to their defaults).
SET enable_join_transitive_predicates = 0; -- with it, the optimizer joins `q2` and `q3` by both columns
SET use_join_disjunctions_push_down = 1;
SET query_plan_join_shard_by_pk_ranges = 0;
SET query_plan_convert_outer_join_to_inner_join = 1;
SET query_plan_merge_filter_into_join_condition = 1;
SET query_plan_merge_filters = 1;
SET query_plan_remove_unused_columns = 1;
SET query_plan_join_order_use_interesting_orders = 0;
SET optimize_move_to_prewhere = 1;
SET max_rows_in_join = 0;
SET max_bytes_in_join = 0;

DROP TABLE IF EXISTS t_x;
DROP TABLE IF EXISTS t_q2;
DROP TABLE IF EXISTS t_q3;
DROP TABLE IF EXISTS t_a;
DROP TABLE IF EXISTS t_b;
DROP TABLE IF EXISTS t_c;
DROP TABLE IF EXISTS t_d;

CREATE TABLE t_x (c1 Int32, c2 Nullable(Int32)) ENGINE = MergeTree ORDER BY c1 SETTINGS auto_statistics_types = '';
CREATE TABLE t_q2 (c1 Int32, c2 Int32) ENGINE = MergeTree ORDER BY c1 SETTINGS auto_statistics_types = '';
CREATE TABLE t_q3 (c1 Int32, c2 Int32) ENGINE = MergeTree ORDER BY c1 SETTINGS auto_statistics_types = '';

CREATE TABLE t_a (k UInt32, g UInt32) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
CREATE TABLE t_b (k UInt32, id UInt32) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
CREATE TABLE t_c (id UInt32, g UInt32) ENGINE = MergeTree ORDER BY g SETTINGS auto_statistics_types = '';
CREATE TABLE t_d (id UInt32, g UInt32) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = '';

INSERT INTO t_x SELECT number % 2800, (number % 2800) % 3 + 1 FROM numbers(20000);
INSERT INTO t_q2 SELECT number, number % 3 + 1 FROM numbers(2800);
INSERT INTO t_q3 SELECT number, number % 40 + 1 FROM numbers(2000);
INSERT INTO t_a SELECT number % 100, (number % 100) % 3 FROM numbers(200000);
INSERT INTO t_b SELECT number % 100, number FROM numbers(20000);
INSERT INTO t_c SELECT number, number % 3 FROM numbers(100);
INSERT INTO t_d SELECT number, number % 3 FROM numbers(2000);

SELECT '-- a part of the condition of the second join connects the two small tables: `x` and `q2` are joined first';
SELECT replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM
(
    EXPLAIN SELECT q2.c2 AS k, count() AS n
    FROM t_x AS x
    INNER JOIN t_q2 AS q2 ON q2.c1 = x.c1
    INNER JOIN t_q3 AS q3 ON q3.c1 = x.c1 AND q3.c2 = q2.c2
    GROUP BY k
)
WHERE explain LIKE '%⋈%' LIMIT 1;

SELECT '-- the same with a `WHERE` condition between the first two tables merged into the second join';
SELECT replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM
(
    EXPLAIN SELECT q2.c2 AS k, count() AS n
    FROM t_x AS x
    INNER JOIN t_q2 AS q2 ON q2.c1 = x.c1
    INNER JOIN t_q3 AS q3 ON q3.c1 = x.c1 AND q3.c2 = q2.c2
    WHERE x.c2 = q2.c2
    GROUP BY k
)
WHERE explain LIKE '%⋈%' LIMIT 1;

SELECT '-- two tables without a condition between them are not joined first when a part of a condition connects each to the third';
SELECT replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM
(
    EXPLAIN SELECT count()
    FROM t_q2 AS q2
    CROSS JOIN t_x AS x
    INNER JOIN t_q3 AS q3 ON q2.c1 < q3.c1 AND x.c1 < q3.c1
)
WHERE explain LIKE '%⋈%' LIMIT 1;

SELECT '-- a much smaller table joined by a part of a condition is still joined first: it filters `b`';
SELECT replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM
(
    EXPLAIN SELECT count()
    FROM t_a AS a
    INNER JOIN t_b AS b ON a.k = b.k
    INNER JOIN t_c AS c ON b.id = c.id AND a.g = c.g
)
WHERE explain LIKE '%⋈%' LIMIT 1;

SELECT '-- the part of a condition covers the sorting key of `d`, so it is likely unique there: `d` filters `b` first';
SELECT replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM
(
    EXPLAIN SELECT count()
    FROM t_a AS a
    INNER JOIN t_b AS b ON a.k = b.k
    INNER JOIN (SELECT id AS i, g FROM t_d) AS d ON b.id = d.i AND a.g = d.g
)
WHERE explain LIKE '%⋈%' LIMIT 1;

SELECT '-- the row counts come from the hash tables of the previous run: the columns have no statistics, `x` and `q2` are joined first';
SELECT count()
FROM t_x AS x
INNER JOIN (SELECT * FROM t_q2 WHERE c1 % 100 != 0) AS q2 ON q2.c1 = x.c1
INNER JOIN (SELECT * FROM t_q3 WHERE c1 % 100 != 0) AS q3 ON q3.c1 = x.c1 AND q3.c2 = q2.c2
SETTINGS join_algorithm = 'hash', max_threads = 2, use_hash_table_stats_for_join_reordering = 1, collect_hash_table_stats_during_joins = 1;
SELECT replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM
(
    EXPLAIN SELECT count()
    FROM t_x AS x
    INNER JOIN (SELECT * FROM t_q2 WHERE c1 % 100 != 0) AS q2 ON q2.c1 = x.c1
    INNER JOIN (SELECT * FROM t_q3 WHERE c1 % 100 != 0) AS q3 ON q3.c1 = x.c1 AND q3.c2 = q2.c2
    SETTINGS join_algorithm = 'hash', max_threads = 2, use_hash_table_stats_for_join_reordering = 1, collect_hash_table_stats_during_joins = 1
)
WHERE explain LIKE '%⋈%' LIMIT 1;

SELECT '-- the result';
SELECT q2.c2 AS k, count() AS n
FROM t_x AS x
INNER JOIN t_q2 AS q2 ON q2.c1 = x.c1
INNER JOIN t_q3 AS q3 ON q3.c1 = x.c1 AND q3.c2 = q2.c2
GROUP BY k
ORDER BY k;

DROP TABLE t_x;
DROP TABLE t_q2;
DROP TABLE t_q3;
DROP TABLE t_a;
DROP TABLE t_b;
DROP TABLE t_c;
DROP TABLE t_d;
