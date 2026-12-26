-- A join that is already optimized enters the join graph of its parent as one relation. When its input tables have no
-- column statistics, its row count is a guess (an equi-join is estimated at its larger input), and the parent used to
-- take it as known next to inputs without any row count, which cost one row each. The parent then ordered its joins
-- and chose its build sides by that mix. Such a join now has no row count for its parent, as before 26.10, so the
-- parent keeps the written sides, and the written order of three or more inputs. The same holds for the guess of 100 rows per array of `arrayJoin`.
-- Each case prints the reads of the plan from top to bottom, or the kind of the top join (`left` keeps the written
-- sides, `right` swaps them).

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
SET enable_join_transitive_predicates = 1;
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

DROP TABLE IF EXISTS t_a;
DROP TABLE IF EXISTS t_e;
DROP TABLE IF EXISTS t_g;
DROP TABLE IF EXISTS t_w;
DROP TABLE IF EXISTS t_s;
DROP TABLE IF EXISTS t_x;
DROP TABLE IF EXISTS t_p1;
DROP TABLE IF EXISTS t_p2;
DROP TABLE IF EXISTS t_m;

CREATE TABLE t_a (c1 Int64) ENGINE = MergeTree ORDER BY c1 SETTINGS auto_statistics_types = '';
CREATE TABLE t_e (c1 Int64, c2 Int64) ENGINE = MergeTree ORDER BY (c1, c2) SETTINGS auto_statistics_types = '';
CREATE TABLE t_g (c1 Int64, c2 Int64, c4 Int32, c5 Int32) ENGINE = MergeTree ORDER BY (c1, c2) SETTINGS auto_statistics_types = '';
CREATE TABLE t_w (c2 Int32, c6 Date32, c7 Int32, c8 Int64, c9 Int32, c10 Int32) ENGINE = MergeTree ORDER BY (c2, c6, c7, c9, c10) SETTINGS auto_statistics_types = '';
CREATE TABLE t_s (c3 Int32, c2 Int32, c6 Date32, c11 Int64, c10 Nullable(Int32), c9 Nullable(Int32)) ENGINE = MergeTree ORDER BY (c2, c3, c6) SETTINGS auto_statistics_types = '';
CREATE TABLE t_x (c1 Int64, c2 Int64, c3 Int64) ENGINE = MergeTree ORDER BY (c1, c2, c3) SETTINGS auto_statistics_types = '';
CREATE TABLE t_p1 (c1 Int64, c12 Date32) ENGINE = MergeTree ORDER BY c1 SETTINGS auto_statistics_types = '';
CREATE TABLE t_p2 (c1 Int64, c13 Date32) ENGINE = MergeTree ORDER BY c1 SETTINGS auto_statistics_types = '';
CREATE TABLE t_m (k String, kind String, v String) ENGINE = MergeTree ORDER BY kind SETTINGS auto_statistics_types = '';

INSERT INTO t_a SELECT number FROM numbers(240000);
INSERT INTO t_e SELECT intDiv(number, 200), number % 200 FROM numbers(150000);
INSERT INTO t_g SELECT 1, number, 10, 30 FROM numbers(1700);
INSERT INTO t_w SELECT intDiv(number, 100), toDate32('2026-01-05') + 7 * (intDiv(number, 10) % 10), 5 * (number % 10), number % 7, 1, 1 FROM numbers(15900);
INSERT INTO t_s SELECT number % 14, intDiv(number, 140), toDate32('2026-01-05') + 7 * (intDiv(number, 14) % 10), 1, 1, 1 FROM numbers(22260);
INSERT INTO t_x SELECT 1, intDiv(number, 56), number % 56 FROM numbers(95200);
INSERT INTO t_p1 SELECT 1, toDate32('2026-01-05') + number % 80 FROM numbers(5900);
INSERT INTO t_p2 SELECT number, toDate32('2026-01-05') FROM numbers(2800);
INSERT INTO t_m SELECT toString(number), 'a', toString(number) FROM numbers(4000);
INSERT INTO t_m SELECT toString(number), 'b', toString(number * 7) FROM numbers(4000);
INSERT INTO t_m SELECT toString(number % 4000), 'c', toString(number * 11) FROM numbers(6000);

SELECT '-- a grid of two `arrayJoin` among tables: the grid is joined with the table of its first join first';
SELECT arrayStringConcat(groupArray(if(explain LIKE '%ReadFromSystemOne%', 'one', extract(explain, 'ReadFromMergeTree \\([^.]+\\.(\\w+)\\)'))), ' ')
FROM
(
    EXPLAIN SELECT count()
    FROM (SELECT p.c1 AS c1, s.c2 AS c2 FROM (SELECT arrayJoin(range(toInt64(0), toInt64(700), toInt64(10))) AS c1) AS p CROSS JOIN (SELECT arrayJoin(range(toInt64(0), toInt64(9))) AS c2) AS s) AS b
    INNER JOIN t_a AS a ON a.c1 = b.c1
    INNER JOIN t_e AS e ON e.c2 = b.c2 AND e.c1 = a.c1
    SETTINGS query_plan_merge_expression_into_join = 0 -- as under `compatibility` below 26.7: the grid stays a join of its own
)
WHERE explain LIKE '%ReadFrom%';

SELECT '-- an aggregation over a join of tables without column statistics among inputs without a row count, `grace_hash`: written order';
SELECT arrayStringConcat(groupArray(if(explain LIKE '%ReadFromSystemOne%', 'one', extract(explain, 'ReadFromMergeTree \\([^.]+\\.(\\w+)\\)'))), ' ')
FROM
(
    EXPLAIN SELECT count(), sum(w.c8 * s.c11)
    FROM t_g AS g
    INNER JOIN (SELECT t.c1 AS c1, any(v.c13) AS a6, max(t.c12) AS a7 FROM t_p1 AS t INNER JOIN t_p2 AS v ON v.c1 = t.c1 GROUP BY t.c1) AS p ON p.c1 = g.c1
    INNER JOIN (SELECT c2, c6, c7, c8, c9, c10 FROM t_w WHERE c2 IN (SELECT toInt32(c2) FROM t_g)) AS w ON w.c2 = toInt32(g.c2) AND (w.c7 = g.c4 OR w.c7 = g.c5) AND w.c6 <= p.a7 AND w.c6 + 6 >= p.a6
    INNER JOIN (SELECT c2, c3, c6, c11, c9, c10 FROM t_s WHERE c2 IN (SELECT toInt32(c2) FROM t_g)) AS s ON s.c2 = w.c2 AND s.c6 = w.c6 AND s.c9 = w.c9 AND s.c10 = w.c10
    INNER JOIN t_x AS x ON x.c1 = g.c1 AND x.c2 = g.c2 AND x.c3 = toInt64(s.c3)
    SETTINGS join_algorithm = 'grace_hash'
)
WHERE explain LIKE '%ReadFrom%';

SELECT '-- every join optimized on its own: the join of the first two tables has no row count and is not built';
SELECT extract(explain, 'Type: (\\w+)')
FROM
(
    EXPLAIN SELECT a.v, b.v, c.v
    FROM t_m AS a
    LEFT JOIN t_m AS b ON a.k = b.k AND b.kind = 'b'
    LEFT JOIN t_m AS c ON a.k = c.k AND c.kind = 'c'
    WHERE a.kind = 'a'
    SETTINGS query_plan_optimize_join_order_limit = 1
)
WHERE explain ILIKE '%Type:%' LIMIT 1;

SELECT '-- the results do not depend on the join order';
SELECT count()
FROM (SELECT p.c1 AS c1, s.c2 AS c2 FROM (SELECT arrayJoin(range(toInt64(0), toInt64(700), toInt64(10))) AS c1) AS p CROSS JOIN (SELECT arrayJoin(range(toInt64(0), toInt64(9))) AS c2) AS s) AS b
INNER JOIN t_a AS a ON a.c1 = b.c1
INNER JOIN t_e AS e ON e.c2 = b.c2 AND e.c1 = a.c1;
SELECT count(), sum(w.c8 * s.c11)
FROM t_g AS g
INNER JOIN (SELECT t.c1 AS c1, any(v.c13) AS a6, max(t.c12) AS a7 FROM t_p1 AS t INNER JOIN t_p2 AS v ON v.c1 = t.c1 GROUP BY t.c1) AS p ON p.c1 = g.c1
INNER JOIN (SELECT c2, c6, c7, c8, c9, c10 FROM t_w WHERE c2 IN (SELECT toInt32(c2) FROM t_g)) AS w ON w.c2 = toInt32(g.c2) AND (w.c7 = g.c4 OR w.c7 = g.c5) AND w.c6 <= p.a7 AND w.c6 + 6 >= p.a6
INNER JOIN (SELECT c2, c3, c6, c11, c9, c10 FROM t_s WHERE c2 IN (SELECT toInt32(c2) FROM t_g)) AS s ON s.c2 = w.c2 AND s.c6 = w.c6 AND s.c9 = w.c9 AND s.c10 = w.c10
INNER JOIN t_x AS x ON x.c1 = g.c1 AND x.c2 = g.c2 AND x.c3 = toInt64(s.c3)
WHERE g.c2 < 100 AND w.c2 < 100 AND s.c2 < 100 AND x.c2 < 100; -- on all the rows it is too slow for CI
SELECT count(), sum(cityHash64(a.v, b.v, c.v)) FROM (
SELECT a.v, b.v, c.v
    FROM t_m AS a
    LEFT JOIN t_m AS b ON a.k = b.k AND b.kind = 'b'
    LEFT JOIN t_m AS c ON a.k = c.k AND c.kind = 'c'
    WHERE a.kind = 'a'
);

DROP TABLE t_a;
DROP TABLE t_e;
DROP TABLE t_g;
DROP TABLE t_w;
DROP TABLE t_s;
DROP TABLE t_x;
DROP TABLE t_p1;
DROP TABLE t_p2;
DROP TABLE t_m;
