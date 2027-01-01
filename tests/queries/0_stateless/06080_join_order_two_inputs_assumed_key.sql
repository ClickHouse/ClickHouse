-- A join of exactly two inputs keeps its written sides when the row estimate of an input rests on a join key
-- assumed unique for lack of NDV statistics. `query_plan_optimize_join_order_limit = 1` optimizes every join on
-- its own, so each sub-join enters the next graph with its estimate. Each case prints the kind of the top join:
-- `left` keeps the written sides (the subquery on the right is built), `right` swaps them.
-- A sub-join of tables without column statistics has no row count for its parent, whatever its kind.
-- https://github.com/ClickHouse/ClickHouse/issues/132551

SET explain_query_plan_default = 'pretty'; -- the asserted lines are part of this format
SET query_plan_optimize_join_order_limit = 1;
SET query_plan_optimize_join_order_randomize = 0;
SET query_plan_join_swap_table = 'auto';
SET use_hash_table_stats_for_join_reordering = 0;
SET enable_join_runtime_filters = 0;
SET enable_parallel_replicas = 0;
SET use_statistics = 0;
-- Pin the settings randomized in CI that change the join graph or the plan shape (to their defaults).
SET automatic_parallel_replicas_mode = 0;
SET enable_join_transitive_predicates = 1;
SET use_join_disjunctions_push_down = 1;
SET query_plan_join_shard_by_pk_ranges = 0;
SET query_plan_convert_outer_join_to_inner_join = 1;
SET query_plan_merge_filter_into_join_condition = 1;
SET query_plan_merge_filters = 1;
SET query_plan_remove_unused_columns = 1;
SET optimize_move_to_prewhere = 1;
SET max_rows_in_join = 0;
SET max_bytes_in_join = 0;
-- The asserted joins are hash joins, and the statistics of `e` and `big` are used where a case enables them.
SET query_plan_join_order_use_interesting_orders = 0;
SET materialize_statistics_on_insert = 1;
SET min_marks_per_part_to_load_statistics = 0;

DROP TABLE IF EXISTS f;
DROP TABLE IF EXISTS d;
DROP TABLE IF EXISTS d2;
DROP TABLE IF EXISTS c;
DROP TABLE IF EXISTS c2;
DROP TABLE IF EXISTS e;
DROP TABLE IF EXISTS big;
DROP TABLE IF EXISTS fm;
DROP TABLE IF EXISTS dm;

CREATE TABLE f (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
CREATE TABLE d (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
CREATE TABLE d2 (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
CREATE TABLE c (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
CREATE TABLE c2 (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
CREATE TABLE e (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = 'uniq_v2';
CREATE TABLE big (k UInt64, y UInt64 STATISTICS(uniq_v2)) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
CREATE TABLE fm (k UInt64, v UInt64) ENGINE = Memory;
CREATE TABLE dm (k UInt64, v UInt64) ENGINE = Memory;

INSERT INTO f SELECT number, number % 7 FROM numbers(2000);
INSERT INTO d SELECT number, number % 5 FROM numbers(2000);
INSERT INTO d2 SELECT number + 1500, number % 5 FROM numbers(2000);
INSERT INTO c SELECT number % 3000, number FROM numbers(9000);
INSERT INTO c2 SELECT number, number FROM numbers(40000);
INSERT INTO e SELECT number, number % 3 FROM numbers(2000);
INSERT INTO big SELECT number, number FROM numbers(30000);
INSERT INTO fm SELECT number, number % 7 FROM numbers(2000);
INSERT INTO dm SELECT number, number % 5 FROM numbers(2000);

SELECT '-- a sub-join without NDV (2 thousand rows, by an assumed key) and an aggregation (9 thousand): written sides';
SELECT extract(explain, 'Type: (\\w+)')
FROM (
    EXPLAIN SELECT count(), sum(d.v), sum(g.s)
    FROM f JOIN d ON d.k = f.k LEFT JOIN (SELECT k, sum(v) AS s FROM c GROUP BY k) AS g ON g.k = f.k
)
WHERE explain ILIKE '%Type:%' LIMIT 1;

SELECT '-- two tables: swapped';
SELECT extract(explain, 'Type: (\\w+)')
FROM (EXPLAIN SELECT count(), sum(c2.v) FROM f LEFT JOIN c2 ON c2.k = f.k)
WHERE explain ILIKE '%Type:%' LIMIT 1;

SELECT '-- a LIMIT above the sub-join gives its own estimate: swapped';
SELECT extract(explain, 'Type: (\\w+)')
FROM (EXPLAIN SELECT count(), sum(c2.v) FROM (SELECT f.k AS k FROM f JOIN d ON d.k = f.k LIMIT 100) AS s LEFT JOIN c2 ON c2.k = s.k)
WHERE explain ILIKE '%Type:%' LIMIT 1;

SELECT '-- ORDER BY ... LIMIT pushed below the joins, a LIMIT equal to the estimate of the sub-join: swapped';
SELECT extract(explain, 'Type: (\\w+)')
FROM (
    EXPLAIN SELECT f.k FROM f LEFT JOIN c2 ON c2.k = f.k LEFT JOIN c2 AS c3 ON c3.k = f.k ORDER BY f.v DESC LIMIT 10
    SETTINGS query_plan_top_k_through_join = 1, query_plan_max_limit_for_top_k_optimization = 1000
)
WHERE explain ILIKE '%Type:%' LIMIT 1;

SELECT '-- LIMIT ... WITH TIES above the sub-join, which has no row count for its parent: the limit is the estimate (ties keep 2574 rows), swapped';
SELECT extract(explain, 'Type: (\\w+)')
FROM (
    EXPLAIN SELECT count(), sum(c2.v)
    FROM (SELECT f.k AS k FROM f LEFT JOIN c ON c.k = f.k ORDER BY f.v LIMIT 2000 WITH TIES) AS s LEFT JOIN c2 ON c2.k = s.k
)
WHERE explain ILIKE '%Type:%' LIMIT 1;

SELECT '-- query_plan_join_swap_table = true: swapped';
SELECT extract(explain, 'Type: (\\w+)')
FROM (
    EXPLAIN SELECT count(), sum(d.v), sum(g.s)
    FROM f JOIN d ON d.k = f.k LEFT JOIN (SELECT k, sum(v) AS s FROM c GROUP BY k) AS g ON g.k = f.k
    SETTINGS query_plan_join_swap_table = 'true'
)
WHERE explain ILIKE '%Type:%' LIMIT 1;

SELECT '-- a sub-join with NDV: swapped';
SELECT extract(explain, 'Type: (\\w+)')
FROM (
    EXPLAIN SELECT count(), sum(e2.v), sum(g.s)
    FROM e JOIN e AS e2 ON e2.k = e.k LEFT JOIN (SELECT k, sum(v) AS s FROM c GROUP BY k) AS g ON g.k = e.k
    SETTINGS use_statistics = 1
)
WHERE explain ILIKE '%Type:%' LIMIT 1;

SELECT '-- a sub-join of Memory tables, exact row counts but no NDV: written sides';
SELECT extract(explain, 'Type: (\\w+)')
FROM (
    EXPLAIN SELECT count(), sum(dm.v), sum(g.s)
    FROM fm JOIN dm ON dm.k = fm.k LEFT JOIN (SELECT k, sum(v) AS s FROM c GROUP BY k) AS g ON g.k = fm.k
)
WHERE explain ILIKE '%Type:%' LIMIT 1;

SELECT '-- a join with NDV above a sub-join without it: written sides';
SELECT extract(explain, 'Type: (\\w+)')
FROM (
    EXPLAIN SELECT count(), sum(d.v), sum(e.v), sum(g.s)
    FROM f JOIN d ON d.k = f.k JOIN e ON e.k = f.k LEFT JOIN (SELECT k, sum(v) AS s FROM c GROUP BY k) AS g ON g.k = f.k
    SETTINGS use_statistics = 1
)
WHERE explain ILIKE '%Type:%' LIMIT 1;

SELECT '-- a global aggregation above the sub-join: swapped';
SELECT extract(explain, 'Type: (\\w+)')
FROM (EXPLAIN SELECT count(), sum(c2.v) FROM (SELECT 1 AS k, count() AS n FROM f JOIN d ON d.k = f.k) AS s LEFT JOIN c2 ON c2.k = s.k)
WHERE explain ILIKE '%Type:%' LIMIT 1;

SELECT '-- a FULL JOIN of tables without column statistics below: written sides';
SELECT extract(explain, 'Type: (\\w+)')
FROM (
    EXPLAIN SELECT count(), sum(d.v), sum(g.s)
    FROM f FULL JOIN d ON d.k = f.k LEFT JOIN (SELECT k, sum(v) AS s FROM c GROUP BY k) AS g ON g.k = f.k
)
WHERE explain ILIKE '%Type:%' LIMIT 1;

SELECT '-- an ANY LEFT JOIN of tables without column statistics below: written sides';
SELECT extract(explain, 'Type: (\\w+)')
FROM (
    EXPLAIN SELECT count(), sum(d.v), sum(g.s)
    FROM f ANY LEFT JOIN d ON d.k = f.k LEFT JOIN (SELECT k, sum(v) AS s FROM c GROUP BY k) AS g ON g.k = f.k
)
WHERE explain ILIKE '%Type:%' LIMIT 1;

SELECT '-- an aggregation by a key whose NDV was clamped to an assumed estimate: written sides';
SELECT extract(explain, 'Type: (\\w+)')
FROM (
    EXPLAIN SELECT count(), sum(s.n), sum(c2.v)
    FROM (SELECT big.y AS y, count() AS n FROM f LEFT JOIN big ON big.k = f.k JOIN c ON c.k = f.k GROUP BY big.y) AS s
    LEFT JOIN c2 ON c2.k = s.y
    SETTINGS use_statistics = 1
)
WHERE explain ILIKE '%Type:%' LIMIT 1;

SELECT '-- an ANY LEFT JOIN over a sub-join without NDV: written sides';
SELECT extract(explain, 'Type: (\\w+)')
FROM (
    EXPLAIN SELECT count(), sum(s.w), sum(c2.v)
    FROM (SELECT f.k AS k, df.w AS w FROM f ANY LEFT JOIN (SELECT d.k AS k, f.v AS w FROM d JOIN f ON f.k = d.k) AS df ON df.k = f.k) AS s
    LEFT JOIN c2 ON c2.k = s.k
)
WHERE explain ILIKE '%Type:%' LIMIT 1;

SELECT '-- the result does not depend on the build sides';
SELECT count(), sum(d.v), sum(g.s)
FROM f JOIN d ON d.k = f.k LEFT JOIN (SELECT k, sum(v) AS s FROM c GROUP BY k) AS g ON g.k = f.k;
SELECT count(), sum(d.v), sum(g.s)
FROM f JOIN d ON d.k = f.k LEFT JOIN (SELECT k, sum(v) AS s FROM c GROUP BY k) AS g ON g.k = f.k
SETTINGS query_plan_join_swap_table = 'true';

SELECT '-- a measured count of the sub-join (500 rows) replaces the assumed estimate: swapped after a run';
SET join_algorithm = 'hash', max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;
SET collect_hash_table_stats_during_joins = 1;
SELECT extract(explain, 'Type: (\\w+)')
FROM (
    EXPLAIN SELECT count(), sum(d2.v), sum(g.s)
    FROM f JOIN d2 ON d2.k = f.k LEFT JOIN (SELECT k, sum(v) AS s FROM c GROUP BY k) AS g ON g.k = f.k
    SETTINGS use_hash_table_stats_for_join_reordering = 1
)
WHERE explain ILIKE '%Type:%' LIMIT 1;
-- The swapped join builds the sub-join, so the run records its size.
SELECT count(), sum(d2.v), sum(g.s)
FROM f JOIN d2 ON d2.k = f.k LEFT JOIN (SELECT k, sum(v) AS s FROM c GROUP BY k) AS g ON g.k = f.k
SETTINGS use_hash_table_stats_for_join_reordering = 1, query_plan_join_swap_table = 'true';
SELECT extract(explain, 'Type: (\\w+)')
FROM (
    EXPLAIN SELECT count(), sum(d2.v), sum(g.s)
    FROM f JOIN d2 ON d2.k = f.k LEFT JOIN (SELECT k, sum(v) AS s FROM c GROUP BY k) AS g ON g.k = f.k
    SETTINGS use_hash_table_stats_for_join_reordering = 1
)
WHERE explain ILIKE '%Type:%' LIMIT 1;

DROP TABLE f;
DROP TABLE d;
DROP TABLE d2;
DROP TABLE c;
DROP TABLE c2;
DROP TABLE e;
DROP TABLE big;
DROP TABLE fm;
DROP TABLE dm;
