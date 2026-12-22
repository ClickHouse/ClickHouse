-- An expression guarded by a short-circuit function in one clause must stay guarded when a later clause reuses it.

DROP TABLE IF EXISTS t_sc_shared;
DROP TABLE IF EXISTS t_sc_shared_l;
DROP TABLE IF EXISTS t_sc_shared_r;
DROP TABLE IF EXISTS t_sc_shared_or;
DROP TABLE IF EXISTS t_sc_shared_mut;

CREATE TABLE t_sc_shared (k UInt64, a UInt64, b UInt64, n Nullable(UInt64)) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_sc_shared VALUES (1, 0, 0, 0), (2, 5, 1, 5);

SELECT 'WHERE -> SELECT';
SELECT k, if(a + b != 0, intDiv(100, a + b), 0) FROM t_sc_shared WHERE if(a + b != 0, intDiv(100, a + b) > 0, 1) ORDER BY k;
SELECT k, if(a + b != 0, intDiv(100, a + b), 0) FROM t_sc_shared WHERE if(a + b != 0, intDiv(100, a + b) > 0, 1) ORDER BY k
SETTINGS query_plan_enable_optimizations = 0, optimize_move_to_prewhere = 0;
SELECT k, if(a + b != 0, intDiv(100, a + b), 0) FROM t_sc_shared WHERE if(a + b != 0, intDiv(100, a + b) > 0, 1) ORDER BY k
SETTINGS short_circuit_function_evaluation = 'force_enable';
SELECT k, if(a + b != 0, intDiv(100, a + b), 0) FROM t_sc_shared WHERE if(a + b != 0, intDiv(100, a + b) > 0, 1) ORDER BY k
SETTINGS compile_expressions = 1, min_count_to_compile_expression = 0;
SELECT k, if(n != 0, intDiv(100, n), 0) FROM t_sc_shared WHERE if(n != 0, intDiv(100, n) > 0, 1) ORDER BY k;
SELECT k, intDiv(100, a) FROM t_sc_shared WHERE a != 0 AND intDiv(100, a) > 0 ORDER BY k
SETTINGS optimize_move_to_prewhere = 0, query_plan_merge_filters = 0;
SELECT k FROM t_sc_shared WHERE if(a + b != 0, intDiv(100, a + b) > 0, 1) ORDER BY k
SETTINGS short_circuit_function_evaluation = 'disable'; -- { serverError ILLEGAL_DIVISION }

SELECT 'WHERE -> GROUP BY';
SELECT intDiv(100, a) AS g, count() FROM t_sc_shared WHERE a != 0 AND intDiv(100, a) > 0 GROUP BY g ORDER BY g
SETTINGS optimize_move_to_prewhere = 0, query_plan_merge_filters = 0;

SELECT 'HAVING -> SELECT';
SELECT k, if(sum(a) != 0, intDiv(100, sum(a)), 0) FROM t_sc_shared GROUP BY k
HAVING if(sum(a) != 0, intDiv(100, sum(a)) > 0, 1) ORDER BY k;

SELECT 'SELECT -> ORDER BY';
SELECT k, if(a != 0, intDiv(100, a), 0) FROM t_sc_shared ORDER BY if(a > 1, intDiv(100, a), 1), k;

SELECT 'Lambda';
SELECT arrayExists(x -> x IN (SELECT number FROM numbers(3)), [k]) AS f, a FROM t_sc_shared WHERE f AND a > 1 ORDER BY ALL
SETTINGS optimize_move_to_prewhere = 0, query_plan_merge_filters = 0;
SELECT arrayMap(x -> x IN (SELECT number FROM numbers(2)), [k, 1]) FROM t_sc_shared WHERE arrayExists(x -> x IN (SELECT number FROM numbers(2)), [k]) ORDER BY ALL
SETTINGS optimize_move_to_prewhere = 0;

SELECT 'LEFT JOIN';
CREATE TABLE t_sc_shared_l (k UInt64, a UInt64, payload String) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_sc_shared_r (k UInt64, b UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_sc_shared_l VALUES (1, 0, 'hello'), (2, 5, 'world');
INSERT INTO t_sc_shared_r VALUES (1, 0), (2, 1);
SELECT l.k, l.payload, if(l.a + r.b != 0, intDiv(100, l.a + r.b), 0) AS safe_div
FROM t_sc_shared_l AS l LEFT JOIN t_sc_shared_r AS r ON l.k = r.k
WHERE if(l.a + r.b != 0, intDiv(100, l.a + r.b) > 0, 1) ORDER BY l.k LIMIT 5;
SELECT l.k, l.payload, if(l.a + r.b != 0, intDiv(100, l.a + r.b), 0) AS safe_div
FROM t_sc_shared_l AS l LEFT JOIN t_sc_shared_r AS r ON l.k = r.k
WHERE if(l.a + r.b != 0, intDiv(100, l.a + r.b) > 0, 1) ORDER BY l.k LIMIT 5
SETTINGS query_plan_lazy_materialization_for_join = 0;

SELECT 'OR';
CREATE TABLE t_sc_shared_or (id UInt64, a UInt8) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_sc_shared_or VALUES (1, 5), (10, 0), (11, 0);
SELECT if(a = 0, 1, intDiv(id, a)) FROM t_sc_shared_or WHERE a = 0 OR intDiv(id, a) > 0 ORDER BY ALL;

SELECT 'Mutation';
CREATE TABLE t_sc_shared_mut (a Int64, b Int64, c Int64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_sc_shared_mut VALUES (0, 0, 0), (5, 0, 0);
ALTER TABLE t_sc_shared_mut
    UPDATE b = b + 1 WHERE 1,
    DELETE WHERE if(a != 0, intDiv(100, a) < 0, 0),
    UPDATE c = if(a != 0, intDiv(100, a), 0) WHERE 1
SETTINGS mutations_sync = 2;
SELECT * FROM t_sc_shared_mut ORDER BY a;

DROP TABLE t_sc_shared;
DROP TABLE t_sc_shared_l;
DROP TABLE t_sc_shared_r;
DROP TABLE t_sc_shared_or;
DROP TABLE t_sc_shared_mut;
