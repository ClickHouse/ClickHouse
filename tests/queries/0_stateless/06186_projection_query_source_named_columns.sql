-- a projection query is resolved against the table columns that it can name: ALIAS columns, flattened Nested columns, dotted names, MATERIALIZED columns and subcolumns

DROP TABLE IF EXISTS t_projection_query_source;
DROP TABLE IF EXISTS t_projection_query_source_subcolumns;
DROP TABLE IF EXISTS t_projection_query_source_dropped;
DROP TABLE IF EXISTS t_projection_query_source_dropped_late;
DROP TABLE IF EXISTS t_projection_query_source_count_lambda;

CREATE TABLE t_projection_query_source
(
    k UInt64,
    a UInt32,
    b UInt32,
    unused String,
    unused_alias ALIAS concat(unused, 'x'),
    n Nested(x UInt8, y String),
    `d.e` UInt8,
    al1 ALIAS a + 1,
    al2 ALIAS al1 * 2,
    m MATERIALIZED b + 1,
    PROJECTION p_alias (SELECT k % 3 AS g, sum(al2) GROUP BY g),
    PROJECTION p_nested (SELECT k % 3 AS g, sum(arraySum(n.x)) GROUP BY g),
    PROJECTION p_where (SELECT k, `d.e`, m WHERE al1 > 3 ORDER BY k),
    PROJECTION p_count (SELECT count()),
    PROJECTION p_count_star (SELECT k % 5 AS g5, count(*) GROUP BY g5),
    PROJECTION p_tuple_strict (SELECT k % 7 AS g7, uniqExact(tuple(* EXCEPT STRICT (unused))) GROUP BY g7)
)
ENGINE = MergeTree ORDER BY k
SETTINGS materialize_projections_on_insert = 1;

INSERT INTO t_projection_query_source (k, a, b, unused, `n.x`, `n.y`, `d.e`)
SELECT number, number % 7, number % 11, 'u', [number % 5, 1], ['s', 't'], number % 2 FROM numbers(100);

SELECT k % 3 AS g, sum(al2) FROM t_projection_query_source GROUP BY g ORDER BY g SETTINGS optimize_use_projections = 1, force_optimize_projection_name = 'p_alias';
SELECT k % 3 AS g, sum(al2) FROM t_projection_query_source GROUP BY g ORDER BY g SETTINGS optimize_use_projections = 0;
SELECT k % 3 AS g, sum(arraySum(n.x)) FROM t_projection_query_source GROUP BY g ORDER BY g SETTINGS optimize_use_projections = 1, force_optimize_projection_name = 'p_nested';
SELECT k % 3 AS g, sum(arraySum(n.x)) FROM t_projection_query_source GROUP BY g ORDER BY g SETTINGS optimize_use_projections = 0;
SELECT k % 5 AS g5, count(*) FROM t_projection_query_source GROUP BY g5 ORDER BY g5 SETTINGS optimize_use_projections = 1, force_optimize_projection_name = 'p_count_star';
SELECT k % 5 AS g5, count(*) FROM t_projection_query_source GROUP BY g5 ORDER BY g5 SETTINGS optimize_use_projections = 0;
SELECT k % 7 AS g7, uniqExact(tuple(* EXCEPT STRICT (unused))) FROM t_projection_query_source GROUP BY g7 ORDER BY g7 SETTINGS optimize_use_projections = 1, force_optimize_projection_name = 'p_tuple_strict';
SELECT k % 7 AS g7, uniqExact(tuple(* EXCEPT STRICT (unused))) FROM t_projection_query_source GROUP BY g7 ORDER BY g7 SETTINGS optimize_use_projections = 0;
SELECT min(k), max(k), count() FROM t_projection_query_source SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1, force_optimize_projection_name = '_minmax_count_projection';
SELECT count(), sum(k), sum(`d.e`), sum(m) FROM mergeTreeProjection(currentDatabase(), 't_projection_query_source', 'p_where');
SELECT count(), sum(k), sum(`d.e`), sum(m) FROM t_projection_query_source WHERE al1 > 3;
SELECT sum(c) FROM (SELECT finalizeAggregation(`count()`) AS c FROM mergeTreeProjection(currentDatabase(), 't_projection_query_source', 'p_count'));

-- a merge calculates the projections again, and the table is loaded again
INSERT INTO t_projection_query_source (k, a, b, unused, `n.x`, `n.y`, `d.e`)
SELECT number, number % 7, number % 11, 'u', [number % 5, 1], ['s', 't'], number % 2 FROM numbers(100, 50);
OPTIMIZE TABLE t_projection_query_source FINAL;
DETACH TABLE t_projection_query_source;
ATTACH TABLE t_projection_query_source;

SELECT k % 3 AS g, sum(al2) FROM t_projection_query_source GROUP BY g ORDER BY g SETTINGS optimize_use_projections = 1, force_optimize_projection_name = 'p_alias';
SELECT k % 3 AS g, sum(al2) FROM t_projection_query_source GROUP BY g ORDER BY g SETTINGS optimize_use_projections = 0;
SELECT k % 3 AS g, sum(arraySum(n.x)) FROM t_projection_query_source GROUP BY g ORDER BY g SETTINGS optimize_use_projections = 1, force_optimize_projection_name = 'p_nested';
SELECT k % 3 AS g, sum(arraySum(n.x)) FROM t_projection_query_source GROUP BY g ORDER BY g SETTINGS optimize_use_projections = 0;
SELECT k % 5 AS g5, count(*) FROM t_projection_query_source GROUP BY g5 ORDER BY g5 SETTINGS optimize_use_projections = 1, force_optimize_projection_name = 'p_count_star';
SELECT k % 5 AS g5, count(*) FROM t_projection_query_source GROUP BY g5 ORDER BY g5 SETTINGS optimize_use_projections = 0;
SELECT k % 7 AS g7, uniqExact(tuple(* EXCEPT STRICT (unused))) FROM t_projection_query_source GROUP BY g7 ORDER BY g7 SETTINGS optimize_use_projections = 1, force_optimize_projection_name = 'p_tuple_strict';
SELECT k % 7 AS g7, uniqExact(tuple(* EXCEPT STRICT (unused))) FROM t_projection_query_source GROUP BY g7 ORDER BY g7 SETTINGS optimize_use_projections = 0;
SELECT min(k), max(k), count() FROM t_projection_query_source SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1, force_optimize_projection_name = '_minmax_count_projection';
SELECT count(), sum(k), sum(`d.e`), sum(m) FROM mergeTreeProjection(currentDatabase(), 't_projection_query_source', 'p_where');
SELECT count(), sum(k), sum(`d.e`), sum(m) FROM t_projection_query_source WHERE al1 > 3;
SELECT sum(c) FROM (SELECT finalizeAggregation(`count()`) AS c FROM mergeTreeProjection(currentDatabase(), 't_projection_query_source', 'p_count'));

CREATE TABLE t_projection_query_source_subcolumns
(
    k UInt64,
    unused String,
    tup Tuple(p UInt8, q UInt8),
    j JSON
)
ENGINE = MergeTree ORDER BY k;

INSERT INTO t_projection_query_source_subcolumns
SELECT number, 'u', (number % 4, number % 6), concat('{"a": ', toString(number), '}') FROM numbers(100);

-- the parts do not have these projections, the optimizer analyzes them for each aggregation
ALTER TABLE t_projection_query_source_subcolumns ADD PROJECTION p_subcolumn (SELECT k % 3 AS g, max(tup.q), sum(tup.p) GROUP BY g);
ALTER TABLE t_projection_query_source_subcolumns ADD PROJECTION p_json (SELECT k % 3 AS g, sum(j.a::Int64) GROUP BY g);

SELECT k % 3 AS g, max(tup.q), sum(tup.p) FROM t_projection_query_source_subcolumns GROUP BY g ORDER BY g SETTINGS optimize_use_projections = 1;
SELECT k % 3 AS g, sum(j.a::Int64) FROM t_projection_query_source_subcolumns GROUP BY g ORDER BY g SETTINGS optimize_use_projections = 1;

-- analysis drops some columns that the stored query names: the unused argument of a lambda, also of a lambda named `count`
-- that gets the columns of `*`, and `NULL IN (b, 1)`
CREATE TABLE t_projection_query_source_dropped
(
    k UInt64,
    a UInt8,
    b UInt8,
    al ALIAS a + (NULL IN (b, 1)),
    PROJECTION p_lambda (WITH (x, y) -> x AS f SELECT k % 3 AS g, sum(f(a, b)) GROUP BY g),
    PROJECTION p_where (SELECT k, a WHERE (a + (NULL IN (b, 1))) IS NULL ORDER BY a),
    PROJECTION p_alias (SELECT k, a WHERE al IS NULL ORDER BY a)
)
ENGINE = MergeTree ORDER BY k;

INSERT INTO t_projection_query_source_dropped SELECT number, number % 7, number % 11 FROM numbers(100);

SELECT k % 3 AS g, sum(a) FROM t_projection_query_source_dropped GROUP BY g ORDER BY g SETTINGS optimize_use_projections = 1;
WITH (x, y) -> x AS f SELECT k % 3 AS g, sum(f(a, b)) FROM t_projection_query_source_dropped GROUP BY g ORDER BY g SETTINGS optimize_use_projections = 1, force_optimize_projection_name = 'p_lambda';
SELECT count(), sum(k), sum(a) FROM mergeTreeProjection(currentDatabase(), 't_projection_query_source_dropped', 'p_where');
SELECT count(), sum(k), sum(a) FROM mergeTreeProjection(currentDatabase(), 't_projection_query_source_dropped', 'p_alias');

CREATE TABLE t_projection_query_source_count_lambda
(
    k UInt64,
    a UInt8,
    b UInt8,
    PROJECTION p_count_lambda (WITH (x, y, z) -> y AS count SELECT k % 5 AS g5, sum(count(*)) GROUP BY g5),
    PROJECTION p_count_alias (SELECT k % 3 AS g3, count(*) AS count GROUP BY g3)
)
ENGINE = MergeTree ORDER BY k;

INSERT INTO t_projection_query_source_count_lambda SELECT number, number % 7, number % 11 FROM numbers(100);
SELECT count() FROM mergeTreeProjection(currentDatabase(), 't_projection_query_source_count_lambda', 'p_count_lambda');
SELECT count() FROM mergeTreeProjection(currentDatabase(), 't_projection_query_source_count_lambda', 'p_count_alias');

-- the parts do not have this projection, the optimizer analyzes it for each aggregation
CREATE TABLE t_projection_query_source_dropped_late (k UInt64, a UInt8, b UInt8) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_projection_query_source_dropped_late SELECT number, number % 7, number % 11 FROM numbers(100);
ALTER TABLE t_projection_query_source_dropped_late ADD PROJECTION p_lambda (WITH (x, y) -> x AS f SELECT sum(f(a, b)));
ALTER TABLE t_projection_query_source_dropped_late ADD PROJECTION p_count_lambda (WITH (x, y, z) -> y AS count SELECT sum(count(*)));
ALTER TABLE t_projection_query_source_dropped_late ADD PROJECTION p_count_identifier (WITH (x, y, z) -> y AS f, f AS count SELECT sum(count(*)));
SELECT sum(a) FROM t_projection_query_source_dropped_late SETTINGS optimize_use_projections = 1;
SELECT sum(a) FROM t_projection_query_source_dropped_late SETTINGS optimize_use_projections = 0;

DROP TABLE t_projection_query_source;
DROP TABLE t_projection_query_source_subcolumns;
DROP TABLE t_projection_query_source_dropped;
DROP TABLE t_projection_query_source_dropped_late;
DROP TABLE t_projection_query_source_count_lambda;
