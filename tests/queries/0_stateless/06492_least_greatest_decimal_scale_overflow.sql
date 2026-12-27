-- `least` and `greatest` of two arguments bring Decimals to a common scale. If an argument does not fit after that,
-- it is beyond every value of the other one: the result is the exact other argument, or an exception.

SET decimal_check_overflow = 1;

SELECT '-- the argument that does not fit is not the result';
SELECT least(toDecimal32('1.5', 8), 1000), least(1000, materialize(toDecimal32('1.5', 8))), greatest(materialize(toDecimal32('-1.5', 8)), materialize(-1000));
SELECT least(toDecimal64('1.5', 17), 1000000000), least(1000000000, materialize(toDecimal64('1.5', 17))), greatest(materialize(toDecimal64('-1.5', 17)), materialize(-1000000000));
SELECT least(toDecimal128('1.5', 30), 1000000000), least(1000000000, materialize(toDecimal128('1.5', 30))), greatest(materialize(toDecimal128('-1.5', 30)), materialize(-1000000000));
SELECT least(toDecimal256('1.5', 70), 1000000000), least(1000000000, materialize(toDecimal256('1.5', 70))), greatest(materialize(toDecimal256('-1.5', 70)), materialize(-1000000000));
SELECT least(toDecimal512('1.5', 150), 1000000000), least(1000000000, materialize(toDecimal512('1.5', 150))), greatest(materialize(toDecimal512('-1.5', 150)), materialize(-1000000000));

-- The argument that does not fit is the result.
SELECT greatest(toDecimal32('1.5', 8), 1000); -- { serverError DECIMAL_OVERFLOW }
SELECT least(-1000, materialize(toDecimal32('-1.5', 8))); -- { serverError DECIMAL_OVERFLOW }
SELECT greatest(materialize(toDecimal32('1.5', 8)), materialize(1000)); -- { serverError DECIMAL_OVERFLOW }
SELECT greatest(toDecimal64('1.5', 17), 1000000000); -- { serverError DECIMAL_OVERFLOW }
SELECT least(-1000000000, materialize(toDecimal64('-1.5', 17))); -- { serverError DECIMAL_OVERFLOW }
SELECT greatest(materialize(toDecimal64('1.5', 17)), materialize(1000000000)); -- { serverError DECIMAL_OVERFLOW }
SELECT greatest(toDecimal128('1.5', 30), 1000000000); -- { serverError DECIMAL_OVERFLOW }
SELECT least(-1000000000, materialize(toDecimal128('-1.5', 30))); -- { serverError DECIMAL_OVERFLOW }
SELECT greatest(materialize(toDecimal128('1.5', 30)), materialize(1000000000)); -- { serverError DECIMAL_OVERFLOW }
SELECT greatest(toDecimal256('1.5', 70), 1000000000); -- { serverError DECIMAL_OVERFLOW }
SELECT least(-1000000000, materialize(toDecimal256('-1.5', 70))); -- { serverError DECIMAL_OVERFLOW }
SELECT greatest(materialize(toDecimal256('1.5', 70)), materialize(1000000000)); -- { serverError DECIMAL_OVERFLOW }
SELECT greatest(toDecimal512('1.5', 150), 1000000000); -- { serverError DECIMAL_OVERFLOW }
SELECT least(-1000000000, materialize(toDecimal512('-1.5', 150))); -- { serverError DECIMAL_OVERFLOW }
SELECT greatest(materialize(toDecimal512('1.5', 150)), materialize(1000000000)); -- { serverError DECIMAL_OVERFLOW }

SELECT '-- the last integers that fit with the scale 3, and the first ones that do not';
SELECT
    greatest(toInt32('2147483'), toDecimal32(0, 3)),
    least(toDecimal32(0, 3), toInt32('-2147483')),
    least(toInt32('2147484'), toDecimal32(0, 3)),
    greatest(toDecimal32(0, 3), toInt32('-2147484'));
SELECT greatest(toInt32('2147484'), toDecimal32(0, 3)); -- { serverError DECIMAL_OVERFLOW }
SELECT least(toDecimal32(0, 3), toInt32('-2147484')); -- { serverError DECIMAL_OVERFLOW }
SELECT
    greatest(toInt64('9223372036854775'), toDecimal64(0, 3)),
    least(toDecimal64(0, 3), toInt64('-9223372036854775')),
    least(toInt64('9223372036854776'), toDecimal64(0, 3)),
    greatest(toDecimal64(0, 3), toInt64('-9223372036854776'));
SELECT greatest(toInt64('9223372036854776'), toDecimal64(0, 3)); -- { serverError DECIMAL_OVERFLOW }
SELECT least(toDecimal64(0, 3), toInt64('-9223372036854776')); -- { serverError DECIMAL_OVERFLOW }
SELECT
    greatest(toInt128('170141183460469231731687303715884105'), toDecimal128(0, 3)),
    least(toDecimal128(0, 3), toInt128('-170141183460469231731687303715884105')),
    least(toInt128('170141183460469231731687303715884106'), toDecimal128(0, 3)),
    greatest(toDecimal128(0, 3), toInt128('-170141183460469231731687303715884106'));
SELECT greatest(toInt128('170141183460469231731687303715884106'), toDecimal128(0, 3)); -- { serverError DECIMAL_OVERFLOW }
SELECT least(toDecimal128(0, 3), toInt128('-170141183460469231731687303715884106')); -- { serverError DECIMAL_OVERFLOW }
SELECT
    greatest(toInt256('57896044618658097711785492504343953926634992332820282019728792003956564819'), toDecimal256(0, 3)),
    least(toDecimal256(0, 3), toInt256('-57896044618658097711785492504343953926634992332820282019728792003956564819')),
    least(toInt256('57896044618658097711785492504343953926634992332820282019728792003956564820'), toDecimal256(0, 3)),
    greatest(toDecimal256(0, 3), toInt256('-57896044618658097711785492504343953926634992332820282019728792003956564820'));
SELECT greatest(toInt256('57896044618658097711785492504343953926634992332820282019728792003956564820'), toDecimal256(0, 3)); -- { serverError DECIMAL_OVERFLOW }
SELECT least(toDecimal256(0, 3), toInt256('-57896044618658097711785492504343953926634992332820282019728792003956564820')); -- { serverError DECIMAL_OVERFLOW }
SELECT
    greatest(toInt512('6703903964971298549787012499102923063739682910296196688861780721860882015036773488400937149083451713845015929093243025426876941405973284973216824503042'), toDecimal512(0, 3)),
    least(toDecimal512(0, 3), toInt512('-6703903964971298549787012499102923063739682910296196688861780721860882015036773488400937149083451713845015929093243025426876941405973284973216824503042')),
    least(toInt512('6703903964971298549787012499102923063739682910296196688861780721860882015036773488400937149083451713845015929093243025426876941405973284973216824503043'), toDecimal512(0, 3)),
    greatest(toDecimal512(0, 3), toInt512('-6703903964971298549787012499102923063739682910296196688861780721860882015036773488400937149083451713845015929093243025426876941405973284973216824503043'));
SELECT greatest(toInt512('6703903964971298549787012499102923063739682910296196688861780721860882015036773488400937149083451713845015929093243025426876941405973284973216824503043'), toDecimal512(0, 3)); -- { serverError DECIMAL_OVERFLOW }
SELECT least(toDecimal512(0, 3), toInt512('-6703903964971298549787012499102923063739682910296196688861780721860882015036773488400937149083451713845015929093243025426876941405973284973216824503043')); -- { serverError DECIMAL_OVERFLOW }

SELECT '-- one row of a column does not fit';
SELECT sum(greatest(toDecimal128(0, 3), if(number = 1500, toInt128(5), 1))) FROM numbers(3000);
SELECT sum(least(toDecimal128(2, 3), if(number = 1500, toInt128('170141183460469231731687303715884106'), 1))) FROM numbers(3000);
SELECT sum(greatest(toDecimal128(0, 3), if(number = 1500, toInt128('170141183460469231731687303715884106'), 1))) FROM numbers(3000); -- { serverError DECIMAL_OVERFLOW }

SELECT '-- two Decimals';
SELECT greatest(CAST('-999999.9' AS Decimal(8, 1)), CAST(0 AS Decimal(7, 4))), least(CAST(0 AS Decimal(7, 4)), CAST('999999.9' AS Decimal(8, 1)));

-- https://github.com/ClickHouse/ClickHouse/issues/146880
SELECT greatest(toInt128('332306998946228968225951765070086143'), toDecimal128(0, 3)); -- { serverError DECIMAL_OVERFLOW }
SELECT greatest(toDecimal128(0, 3), toInt128('332306998946228968225951765070086143')); -- { serverError DECIMAL_OVERFLOW }
SELECT greatest(toUInt64(12500000000000000), CAST(0 AS Decimal(32, 32))); -- { serverError DECIMAL_OVERFLOW }
SELECT greatest(CAST(0 AS Decimal(32, 32)), toUInt64(12500000000000000)); -- { serverError DECIMAL_OVERFLOW }

SELECT '-- the result types';
SELECT
    toTypeName(greatest(toInt128(0), toDecimal128(0, 3))),
    toTypeName(greatest(toUInt64(0), CAST(0 AS Decimal(32, 32)))),
    toTypeName(greatest(CAST(0 AS Decimal(8, 1)), CAST(0 AS Decimal(7, 4))));

-- No exception without the check. The values are not specified.
SELECT greatest(toInt32(2147484), toDecimal32(0, 3)), greatest(toInt128('170141183460469231731687303715884106'), toDecimal128(0, 3)) FORMAT Null SETTINGS decimal_check_overflow = 0;

SELECT '-- a column and a constant on the right';
SELECT least(materialize(toDecimal64('1.5', 17)), 1000000000), greatest(materialize(toDecimal64('-1.5', 17)), -1000000000);
SELECT least(materialize(toDecimal128('1.5', 30)), 1000000000), greatest(materialize(-1000000000), toDecimal128('-1.5', 30));
SELECT greatest(materialize(toDecimal128('1.5', 30)), 1000000000); -- { serverError DECIMAL_OVERFLOW }
SELECT greatest(materialize(1000000000), toDecimal128('1.5', 30)); -- { serverError DECIMAL_OVERFLOW }

SELECT '-- the rows that a condition rejects do not throw';
SET short_circuit_function_evaluation = 'enable';
SELECT if(x < 1000, greatest(x, toDecimal128(0, 3)), 0)
FROM (SELECT arrayJoin([toInt128(1), toInt128('332306998946228968225951765070086143')]) AS x) ORDER BY x;
SELECT multiIf(x >= 1000, 0, greatest(x, toDecimal128(0, 3)))
FROM (SELECT arrayJoin([toInt128(1), toInt128('332306998946228968225951765070086143')]) AS x) ORDER BY x;
SELECT x < 1000 AND greatest(x, toDecimal128(0, 3)) > 0
FROM (SELECT arrayJoin([toInt128(1), toInt128('332306998946228968225951765070086143')]) AS x) ORDER BY x;
SELECT x >= 1000 OR greatest(x, toDecimal128(0, 3)) > 0
FROM (SELECT arrayJoin([toInt128(1), toInt128('332306998946228968225951765070086143')]) AS x) ORDER BY x;
SELECT sum(if(x < 1000, greatest(x, toDecimal128(0, 3)), 0))
FROM (SELECT arrayJoin([toInt128(1), toInt128('332306998946228968225951765070086143')]) AS x)
SETTINGS optimize_rewrite_aggregate_function_with_if = 1;
SELECT if(d > -1000, least(d, toDecimal128('1.5', 30)), 0)
FROM (SELECT arrayJoin([toDecimal128(1, 0), toDecimal128(-1000000000, 0)]) AS d) ORDER BY d;
-- The value behind a NULL is not used.
SELECT greatest(nullIf(x, toInt128('332306998946228968225951765070086143')), toDecimal128(0, 3))
FROM (SELECT arrayJoin([toInt128(1), toInt128('332306998946228968225951765070086143')]) AS x) ORDER BY x
SETTINGS least_greatest_legacy_null_behavior = 1;

DROP TABLE IF EXISTS t_least_greatest_short_circuit;
CREATE TABLE t_least_greatest_short_circuit (x Int128) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_least_greatest_short_circuit VALUES (1), (332306998946228968225951765070086143);
SELECT x FROM t_least_greatest_short_circuit WHERE x < 1000 AND greatest(x, toDecimal128(0, 3)) > 0;
SELECT x FROM t_least_greatest_short_circuit PREWHERE x < 1000 AND greatest(x, toDecimal128(0, 3)) > 0;
DROP TABLE t_least_greatest_short_circuit;

-- A row that is not rejected still throws. Without the short-circuit evaluation, a rejected row throws too.
SELECT if(x >= 1000, greatest(x, toDecimal128(0, 3)), 0)
FROM (SELECT arrayJoin([toInt128(1), toInt128('332306998946228968225951765070086143')]) AS x); -- { serverError DECIMAL_OVERFLOW }
SELECT if(x < 1000, greatest(x, toDecimal128(0, 3)), 0)
FROM (SELECT arrayJoin([toInt128(1), toInt128('332306998946228968225951765070086143')]) AS x)
SETTINGS short_circuit_function_evaluation = 'disable'; -- { serverError DECIMAL_OVERFLOW }

SELECT '-- `sum(if(...))` is rewritten to `sumIf` if the scales are equal, the result has up to 64 bits, or nothing is checked';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT sum(if(a > 1, least(a, b), 0)) FROM (SELECT toDecimal128(number, 3) AS a, toDecimal128(number * 2, 3) AS b FROM numbers(3)))
WHERE explain LIKE '%sumIf%' SETTINGS optimize_rewrite_aggregate_function_with_if = 1, optimize_rewrite_sum_if_to_count_if = 0;
SELECT count() FROM (EXPLAIN QUERY TREE SELECT sum(if(a > 1, least(a, b), 0)) FROM (SELECT toDecimal64(number, 3) AS a, toDecimal64(number, 5) AS b FROM numbers(3)))
WHERE explain LIKE '%sumIf%' SETTINGS optimize_rewrite_aggregate_function_with_if = 1, optimize_rewrite_sum_if_to_count_if = 0;
SELECT count() FROM (EXPLAIN QUERY TREE SELECT sum(if(a > 1, least(a, b), 0)) FROM (SELECT toDecimal128(number, 3) AS a, toDecimal128(number, 5) AS b FROM numbers(3)))
WHERE explain LIKE '%sumIf%' SETTINGS optimize_rewrite_aggregate_function_with_if = 1, optimize_rewrite_sum_if_to_count_if = 0;
SELECT count() FROM (EXPLAIN QUERY TREE SELECT sum(if(a > 1, least(a, b), 0)) FROM (SELECT toDecimal128(number, 3) AS a, toDecimal128(number, 5) AS b FROM numbers(3)))
WHERE explain LIKE '%sumIf%' SETTINGS optimize_rewrite_aggregate_function_with_if = 1, optimize_rewrite_sum_if_to_count_if = 0, decimal_check_overflow = 0;

-- Only skip short-circuit evaluation if the entire native range fits after rescaling.
SELECT count() FROM (EXPLAIN QUERY TREE SELECT sum(if(a > 1, greatest(a, 0), 0)) FROM (SELECT toDecimal128(number, 2) AS a, number AS b FROM numbers(3)))
WHERE explain LIKE '%sumIf%' SETTINGS optimize_rewrite_aggregate_function_with_if = 1, optimize_rewrite_sum_if_to_count_if = 0;
SELECT count() FROM (EXPLAIN QUERY TREE SELECT sum(if(a > 1, least(b, a), 0)) FROM (SELECT toDecimal128(number, 19) AS a, toInt64(number) AS b FROM numbers(3)))
WHERE explain LIKE '%sumIf%' SETTINGS optimize_rewrite_aggregate_function_with_if = 1, optimize_rewrite_sum_if_to_count_if = 0;
SELECT count() FROM (EXPLAIN QUERY TREE SELECT sum(if(a > 1, greatest(a, b), 0)) FROM (SELECT toDecimal128(number, 19) AS a, number AS b FROM numbers(3)))
WHERE explain LIKE '%sumIf%' SETTINGS optimize_rewrite_aggregate_function_with_if = 1, optimize_rewrite_sum_if_to_count_if = 0;
SELECT count() FROM (EXPLAIN QUERY TREE SELECT sum(if(a > 1, least(a, b), 0)) FROM (SELECT toDecimal128(number, 3) AS a, toDecimal64(number, 1) AS b FROM numbers(3)))
WHERE explain LIKE '%sumIf%' SETTINGS optimize_rewrite_aggregate_function_with_if = 1, optimize_rewrite_sum_if_to_count_if = 0;
SELECT count() FROM (EXPLAIN QUERY TREE SELECT sum(if(a > 1, greatest(a, b), 0)) FROM (SELECT toDecimal128(number, 2) AS a, toUInt128(number) AS b FROM numbers(3)))
WHERE explain LIKE '%sumIf%' SETTINGS optimize_rewrite_aggregate_function_with_if = 1, optimize_rewrite_sum_if_to_count_if = 0;
SELECT count() FROM (EXPLAIN QUERY TREE SELECT sum(if(a > 1, least(b, a), 0)) FROM (SELECT toDecimal128(number, 2) AS a, toInt256(number) AS b FROM numbers(3)))
WHERE explain LIKE '%sumIf%' SETTINGS optimize_rewrite_aggregate_function_with_if = 1, optimize_rewrite_sum_if_to_count_if = 0;
SELECT count() FROM (EXPLAIN QUERY TREE SELECT sum(if(a > 1, greatest(a, b), 0)) FROM (SELECT toDecimal256(number, 2) AS a, toUInt128(number) AS b FROM numbers(3)))
WHERE explain LIKE '%sumIf%' SETTINGS optimize_rewrite_aggregate_function_with_if = 1, optimize_rewrite_sum_if_to_count_if = 0;
