-- Integer division and modulo must not throw on rows that a short-circuit condition rejects.
SET short_circuit_function_evaluation = 'enable';

SELECT 'float dividend';
SELECT if(isFinite(x), intDiv(x, 2), 0) FROM (SELECT arrayJoin([5., inf, nan, -5.]) AS x);
SELECT if(isFinite(x), intDivOrZero(x, 2), 0) FROM (SELECT arrayJoin([5., inf, nan, -5.]) AS x);
SELECT if(isFinite(x), intDivOrNull(x, 2), 0) FROM (SELECT arrayJoin([5., inf, nan, -5.]) AS x);
SELECT if(isFinite(x), intDiv(x, 2), 0) FROM (SELECT toFloat32(arrayJoin([5., inf, nan, -5.])) AS x);
SELECT if(isFinite(x), intDiv(x, 2), 0) FROM (SELECT toBFloat16(arrayJoin([5., inf, nan, -5.])) AS x);
SELECT if(isFinite(x), intDiv(x, 2), 0) FROM (SELECT toNullable(arrayJoin([5., inf, nan, -5.])) AS x);
SELECT if(isFinite(x), intDiv(x, 2), 0) FROM (SELECT toLowCardinality(arrayJoin([5., inf, nan, -5.])) AS x);
SELECT if(isFinite(x), intDiv(x, 2), 0) FROM (SELECT toLowCardinality(toNullable(arrayJoin([5., inf, nan, -5.]))) AS x);
SELECT if(isFinite(x[1]), intDiv(x, 2), [0]) FROM (SELECT arrayJoin([[5.], [inf]]) AS x);
SELECT if(isFinite(x), intDiv(x, [2]), [0]) FROM (SELECT arrayJoin([5., inf]) AS x);
SELECT if(abs(x) < 1e18, intDiv(x, 10), 0) FROM (SELECT arrayJoin([25., 1e300]) AS x);

SELECT 'float divisor';
SELECT if(x < 100, intDiv(x, 0.5), 0) FROM (SELECT arrayJoin([toInt64(3), toInt64(9223372036854775807)]) AS x);
SELECT if(x < 100, intDivOrZero(x, 0.5), 0) FROM (SELECT arrayJoin([toInt64(3), toInt64(9223372036854775807)]) AS x);
SELECT if(x < 100, intDivOrNull(x, 0.5), 0) FROM (SELECT arrayJoin([toInt64(3), toInt64(9223372036854775807)]) AS x);
SELECT if(x < 100, intDiv(x, 2.), 0) FROM (SELECT arrayJoin([toUInt64(3), toUInt64(18446744073709551615)]) AS x);
SELECT if(x < 100, intDiv(x, 0.5), 0) FROM (SELECT arrayJoin([toUInt8(3), toUInt8(255)]) AS x);
SELECT if(x < 100, intDiv(x, toFloat32(4)), 0) FROM (SELECT arrayJoin([toUInt128(3), toUInt128('340282366920938463463374607431768211455')]) AS x);
SELECT if(y > 1e290, intDivOrZero(1e300, y), 0) FROM (SELECT arrayJoin([1e299, 1e-300]) AS y);
SELECT if(y > 0.5, intDivOrZero(x, y), 0) FROM (SELECT materialize(toInt64(5)) AS x, arrayJoin([2., 1e-300]) AS y);
SELECT if(y > 0.5, intDivOrNull(x, y), 0) FROM (SELECT materialize(toInt64(5)) AS x, arrayJoin([2., 1e-300]) AS y);

SELECT 'values that no row uses';
SELECT if(isFinite(x), intDivOrZero(x, 2), 0) FROM (SELECT toLowCardinality(arrayJoin([5., inf, nan, -5.])) AS x);
SELECT if(x < 100, intDivOrZero(x, 0.5), 0) FROM (SELECT toLowCardinality(arrayJoin([toInt64(3), toInt64(9223372036854775807)])) AS x);
SELECT if(y > 0.5, intDivOrZero(1000, y), 0) FROM (SELECT toLowCardinality(arrayJoin([2., 1e-300])) AS y);
SELECT intDivOrZero(nullIf(x, inf), 2) FROM (SELECT arrayJoin([5., inf]) AS x);

SELECT 'other consumers';
SELECT countIf(isFinite(x) AND intDiv(x, 2) >= 0) FROM (SELECT arrayJoin([5., inf, nan, -5.]) AS x);
SELECT countIf(NOT isFinite(x) OR intDiv(x, 2) >= 0) FROM (SELECT arrayJoin([5., inf, nan, -5.]) AS x);
SELECT multiIf(NOT isFinite(x), 0, intDiv(x, 2)) FROM (SELECT arrayJoin([5., inf, nan, -5.]) AS x);
SELECT multiIf(NOT isFinite(x), 0, x < 0, -1, intDiv(x, 2)) FROM (SELECT arrayJoin([5., inf, nan, -5.]) AS x);
SELECT sum(if(isFinite(x), intDiv(x, 2), 0)) FROM (SELECT arrayJoin([5., inf, nan, -5.]) AS x);
DROP TABLE IF EXISTS t_int_div_short_circuit;
CREATE TABLE t_int_div_short_circuit (i Int64, x Float64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_int_div_short_circuit VALUES (1, 5.), (2, inf), (-9223372036854775808, -5.);
SELECT i FROM t_int_div_short_circuit PREWHERE isFinite(x) AND intDiv(x, 2) >= 0 ORDER BY i;
SELECT x FROM t_int_div_short_circuit PREWHERE i > -100 AND intDiv(i, -1) < 100 ORDER BY x;
-- With query_plan_merge_filters = 0, a PREWHERE step filters the rows of the next step only if that step may throw.
-- With 'disable' the AND of an unsplit PREWHERE is eager, so only that step filter keeps the rejected rows from the division.
SELECT i FROM t_int_div_short_circuit PREWHERE i != 2 AND intDiv(x, 2) >= 0 ORDER BY i SETTINGS enable_multiple_prewhere_read_steps = 1, query_plan_merge_filters = 0, short_circuit_function_evaluation = 'disable';
SELECT x FROM t_int_div_short_circuit PREWHERE x > 0 AND intDiv(i, -1) < 100 ORDER BY x SETTINGS enable_multiple_prewhere_read_steps = 1, query_plan_merge_filters = 0, short_circuit_function_evaluation = 'disable';
DROP TABLE t_int_div_short_circuit;

SELECT 'negative divisor';
SELECT if(x > -100, intDiv(x, -1), 0) FROM (SELECT arrayJoin([toInt8(5), toInt8(-128)]) AS x);
SELECT if(x > -100, intDiv(x, -1), 0) FROM (SELECT arrayJoin([toInt16(5), toInt16(-32768)]) AS x);
SELECT if(x > -100, intDiv(x, -1), 0) FROM (SELECT arrayJoin([toInt64(5), toInt64(-9223372036854775808)]) AS x);
SELECT if(x > -100, intDiv(x, -1), 0) FROM (SELECT arrayJoin([toInt128(5), toInt128('-170141183460469231731687303715884105728')]) AS x);
SELECT if(x > -100, intDiv(x, -1), 0) FROM (SELECT arrayJoin([toInt512(5), toInt512('-6703903964971298549787012499102923063739682910296196688861780721860882015036773488400937149083451713845015929093243025426876941405973284973216824503042048')]) AS x);
SELECT if(x < 100, intDiv(x, -1), 0) FROM (SELECT arrayJoin([toUInt8(5), toUInt8(128)]) AS x);
SELECT if(x < toIPv6('1::'), intDiv(x, -1), 0) FROM (SELECT arrayJoin([toIPv6('::1'), toIPv6('8000::')]) AS x);
SELECT if(x > -100, intDiv(x, toUInt8(255)), 0) FROM (SELECT arrayJoin([toInt8(5), toInt8(-128)]) AS x);
SELECT if(x > -100, intDiv(x, toUInt64(18446744073709551615)), 0) FROM (SELECT arrayJoin([toInt64(5), toInt64(-9223372036854775808)]) AS x);
SELECT if(x > -100, intDiv(x, toNullable(-1)), 0) FROM (SELECT arrayJoin([toInt64(5), toInt64(-9223372036854775808)]) AS x);
SELECT if(x[1] > -100, intDiv(x, -1), [0]) FROM (SELECT arrayJoin([[toInt64(5)], [toInt64(-9223372036854775808)]]) AS x);
SELECT if(x > -100, intDiv(x, [2, -1]), [0, 0]) FROM (SELECT arrayJoin([toInt64(5), toInt64(-9223372036854775808)]) AS x);
SELECT if(x > -100, positiveModulo(x, -1), 0) FROM (SELECT arrayJoin([toInt8(5), toInt8(-128)]) AS x);
SELECT if(x > -100, moduloLegacy(x, -1), 0) FROM (SELECT arrayJoin([toInt8(5), toInt8(-128)]) AS x);
SELECT if(x > -100, x % -1, 0) FROM (SELECT arrayJoin([toInt8(5), toInt8(-128)]) AS x);
SELECT if(x > -100, positiveModulo(x, -1), 0) FROM (SELECT arrayJoin([toInt128(5), toInt128('-170141183460469231731687303715884105728')]) AS x);
SELECT if(x > -100, moduloLegacy(x, -1), 0) FROM (SELECT arrayJoin([toInt128(5), toInt128('-170141183460469231731687303715884105728')]) AS x);
SELECT if(x > -100, x % -1, 0) FROM (SELECT arrayJoin([toInt128(5), toInt128('-170141183460469231731687303715884105728')]) AS x);
SELECT if(x >= 0, positiveModulo(x, toInt8(-128)), 0) FROM (SELECT arrayJoin([toInt8(1), toInt8(-1)]) AS x);
SELECT if(x >= 0, positiveModulo(x, toInt8(-128)), 0) FROM (SELECT arrayJoin([1., -1.]) AS x);
SELECT if(x >= 0, positiveModulo(x, -1.7976931348623157e308), 0) FROM (SELECT arrayJoin([toInt8(1), toInt8(-1)]) AS x);
SELECT if(x >= 0, positiveModuloOrNull(x, toInt8(-128)), 0) FROM (SELECT arrayJoin([toInt8(1), toInt8(-1)]) AS x);
SELECT if(x >= 0, positiveModuloOrNull(x, materialize(toInt8(-128))), 0) FROM (SELECT arrayJoin([toInt8(1), toInt8(-1)]) AS x);
SELECT if(x >= 0, positiveModuloOrNull(x, -1.7976931348623157e308), 0) FROM (SELECT arrayJoin([toInt8(1), toInt8(-1)]) AS x);
SELECT if(x >= 0, positiveModuloOrNull(x, materialize(-1.7976931348623157e308)), 0) FROM (SELECT arrayJoin([toInt8(1), toInt8(-1)]) AS x);

SELECT 'sumIf rewrite is kept';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT sum(if(number % 2 = 0, intDiv(number, 10), 0)) FROM (SELECT number, toInt64(number) AS i64, toInt32(number) AS i32 FROM numbers(10)) SETTINGS optimize_rewrite_aggregate_function_with_if = 1) WHERE explain ILIKE '%sumIf%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT sum(if(number % 2 = 0, intDiv(i64, 10), 0)) FROM (SELECT number, toInt64(number) AS i64, toInt32(number) AS i32 FROM numbers(10)) SETTINGS optimize_rewrite_aggregate_function_with_if = 1) WHERE explain ILIKE '%sumIf%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT sum(if(number % 2 = 0, intDiv(i32, 100000), 0)) FROM (SELECT number, toInt64(number) AS i64, toInt32(number) AS i32 FROM numbers(10)) SETTINGS optimize_rewrite_aggregate_function_with_if = 1) WHERE explain ILIKE '%sumIf%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT sum(if(number % 2 = 0, intDiv(i64, toUInt128(1)), 0)) FROM (SELECT number, toInt64(number) AS i64, toInt32(number) AS i32 FROM numbers(10)) SETTINGS optimize_rewrite_aggregate_function_with_if = 1) WHERE explain ILIKE '%sumIf%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT sum(if(number % 2 = 0, intDiv(i64, 2.), 0)) FROM (SELECT number, toInt64(number) AS i64, toInt32(number) AS i32 FROM numbers(10)) SETTINGS optimize_rewrite_aggregate_function_with_if = 1) WHERE explain ILIKE '%sumIf%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT sum(if(number % 2 = 0, intDiv(i64, -2.), 0)) FROM (SELECT number, toInt64(number) AS i64, toInt32(number) AS i32 FROM numbers(10)) SETTINGS optimize_rewrite_aggregate_function_with_if = 1) WHERE explain ILIKE '%sumIf%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT sum(if(number % 2 = 0, intDiv(i64, toBFloat16(2)), 0)) FROM (SELECT number, toInt64(number) AS i64, toInt32(number) AS i32 FROM numbers(10)) SETTINGS optimize_rewrite_aggregate_function_with_if = 1) WHERE explain ILIKE '%sumIf%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT sum(if(number % 2 = 0, i64 % 10, 0)) FROM (SELECT number, toInt64(number) AS i64, toInt32(number) AS i32 FROM numbers(10)) SETTINGS optimize_rewrite_aggregate_function_with_if = 1) WHERE explain ILIKE '%sumIf%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT sum(if(number % 2 = 0, positiveModulo(i64, 7), 0)) FROM (SELECT number, toInt64(number) AS i64, toInt32(number) AS i32 FROM numbers(10)) SETTINGS optimize_rewrite_aggregate_function_with_if = 1) WHERE explain ILIKE '%sumIf%';
