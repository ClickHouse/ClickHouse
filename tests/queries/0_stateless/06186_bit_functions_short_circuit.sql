-- A negative shift count of `bitShiftLeft`/`bitShiftRight` and a bit position out of range of `bitTest`/`bitTestAny`/`bitTestAll`
-- throw, so the rows that a short-circuit condition rejects must not reach these functions.

SET short_circuit_function_evaluation = 'enable';

SELECT x, if(x >= 0, bitShiftLeft(1, x), 0) FROM (SELECT toInt64(number) - 1 AS x FROM numbers(3)) ORDER BY x;
SELECT x, if(x >= 0, bitShiftRight(8, x), 0) FROM (SELECT toInt64(number) - 1 AS x FROM numbers(3)) ORDER BY x;
SELECT x, multiIf(x < 0, 0, bitShiftLeft(1, x)) FROM (SELECT toInt64(number) - 1 AS x FROM numbers(3)) ORDER BY x;
SELECT x, x >= 0 AND bitShiftLeft(1, x) > 0 FROM (SELECT toInt64(number) - 1 AS x FROM numbers(3)) ORDER BY x;
SELECT x, x < 0 OR bitShiftRight(8, x) > 4 FROM (SELECT toInt64(number) - 1 AS x FROM numbers(3)) ORDER BY x;
SELECT x, if(x >= 0, hex(bitShiftLeft('a', x)), '') FROM (SELECT toInt64(number) - 1 AS x FROM numbers(3)) ORDER BY x;
SELECT x, if(x >= 0, hex(bitShiftRight(toFixedString('ab', 2), x)), '') FROM (SELECT toInt64(number) - 1 AS x FROM numbers(3)) ORDER BY x;
SELECT x, if(x >= 0, bitShiftLeft(1, x), 0) FROM (SELECT toNullable(toInt64(number) - 1) AS x FROM numbers(3)) ORDER BY x;
SELECT sum(if(x >= 0, bitShiftLeft(1, x), 0)) FROM (SELECT toInt64(number) - 1 AS x FROM numbers(3))
SETTINGS optimize_rewrite_aggregate_function_with_if = 1, optimize_rewrite_sum_if_to_count_if = 0;

SELECT x, if(x < 8, bitTest(toUInt8(1), x), 0) FROM (SELECT toUInt64(number * 100) AS x FROM numbers(2)) ORDER BY x;
SELECT x, x < 8 AND bitTest(toUInt8(1), x) FROM (SELECT toUInt64(number * 100) AS x FROM numbers(2)) ORDER BY x;
SELECT x, if(x >= 0, bitTest(toUInt8(1), x), 0) FROM (SELECT toInt64(number) - 1 AS x FROM numbers(3)) ORDER BY x;
SELECT x, if(x < 8, bitTest(toUInt8(1), x), 0) FROM (SELECT toNullable(toUInt64(number * 100)) AS x FROM numbers(2)) ORDER BY x;
SELECT x, if(x < 8, bitTestAny(toUInt8(1), x), 0) FROM (SELECT toUInt64(number * 100) AS x FROM numbers(2)) ORDER BY x;
SELECT x, x < 8 AND bitTestAll(toUInt8(3), 1, x) FROM (SELECT toUInt64(number * 100) AS x FROM numbers(2)) ORDER BY x;
SELECT sum(if(x < 8, bitTest(toUInt8(1), x), 0)) FROM (SELECT toUInt64(number * 100) AS x FROM numbers(2))
SETTINGS optimize_rewrite_aggregate_function_with_if = 1, optimize_rewrite_sum_if_to_count_if = 0;

DROP TABLE IF EXISTS t_bit_functions_short_circuit;
CREATE TABLE t_bit_functions_short_circuit (k UInt64, x Int64, p UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_bit_functions_short_circuit SELECT number, toInt64(number) - 1, number * 100 FROM numbers(3);
SELECT count() FROM t_bit_functions_short_circuit PREWHERE x >= 0 AND bitShiftLeft(1, x) > 0;
SELECT count() FROM t_bit_functions_short_circuit PREWHERE p < 8 AND bitTest(toUInt8(1), p);
DROP TABLE t_bit_functions_short_circuit;

-- An unsigned or constant shift count and a constant bit position cannot throw for some rows only, so `sum(if(...))` is still rewritten to `sumIf`.
SELECT count() FROM (EXPLAIN QUERY TREE SELECT sum(if(number > 0, bitShiftLeft(1, number), 0)) FROM numbers(3))
WHERE explain LIKE '%sumIf%' SETTINGS optimize_rewrite_aggregate_function_with_if = 1, optimize_rewrite_sum_if_to_count_if = 0;
SELECT count() FROM (EXPLAIN QUERY TREE SELECT sum(if(number > 0, bitTest(number, 1), 0)) FROM numbers(3))
WHERE explain LIKE '%sumIf%' SETTINGS optimize_rewrite_aggregate_function_with_if = 1, optimize_rewrite_sum_if_to_count_if = 0;
SELECT count() FROM (EXPLAIN QUERY TREE SELECT sum(if(x >= 0, bitShiftLeft(1, x), 0)) FROM (SELECT toInt64(number) - 1 AS x FROM numbers(3)))
WHERE explain LIKE '%sumIf%' SETTINGS optimize_rewrite_aggregate_function_with_if = 1, optimize_rewrite_sum_if_to_count_if = 0;
SELECT count() FROM (EXPLAIN QUERY TREE SELECT sum(if(x < 8, bitTest(toUInt8(1), x), 0)) FROM (SELECT toUInt64(number * 100) AS x FROM numbers(2)))
WHERE explain LIKE '%sumIf%' SETTINGS optimize_rewrite_aggregate_function_with_if = 1, optimize_rewrite_sum_if_to_count_if = 0;

SELECT if(x >= 0, bitShiftLeft(1, x), 0) FROM (SELECT toInt64(number) - 1 AS x FROM numbers(3)) SETTINGS short_circuit_function_evaluation = 'disable'; -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT if(x < 8, bitTest(toUInt8(1), x), 0) FROM (SELECT toUInt64(number * 100) AS x FROM numbers(2)) SETTINGS short_circuit_function_evaluation = 'disable'; -- { serverError PARAMETER_OUT_OF_BOUND }

-- Wide integer values, including nullable ones, are supported even inside guarded branches.
SELECT if(number > 5, bitTest(toUInt128(1), number), 0) FROM numbers(2) ORDER BY number;
SELECT if(x > 5, bitTestAny(x, p), 0) FROM (SELECT toNullable(toUInt128(number)) AS x, number AS p FROM numbers(2)) ORDER BY p;

-- A wide bit position is rejected during type checking, even behind a condition.
SELECT if(x > 5, bitTestAny(toUInt8(1), x), 0) FROM (SELECT toNullable(toUInt128(number)) AS x FROM numbers(2)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- Out-of-range positions in excluded rows must not be evaluated for wide values.
SELECT if(p < 128, bitTest(toUInt128(1), p), 0) FROM (SELECT number * 128 AS p FROM numbers(2)) ORDER BY p;
SELECT if(p < 256, bitTest(toUInt256(1), p), 0) FROM (SELECT number * 256 AS p FROM numbers(2)) ORDER BY p
SETTINGS short_circuit_function_evaluation = 'force_enable';
SELECT if(p < 128, bitTestAny(toUInt128(1), p), 0) FROM (SELECT number * 128 AS p FROM numbers(2)) ORDER BY p;
SELECT if(p < 256, bitTestAll(toUInt256(1), p), 0) FROM (SELECT number * 256 AS p FROM numbers(2)) ORDER BY p;
SELECT sum(if(p < 128, bitTest(toUInt128(1), p), 0)) FROM (SELECT number * 128 AS p FROM numbers(2))
SETTINGS optimize_rewrite_aggregate_function_with_if = 1, optimize_rewrite_sum_if_to_count_if = 0;

-- Disabling short-circuiting still evaluates the out-of-range position.
SELECT if(p < 128, bitTest(toUInt128(1), p), 0) FROM (SELECT number * 128 AS p FROM numbers(2))
SETTINGS short_circuit_function_evaluation = 'disable'; -- { serverError PARAMETER_OUT_OF_BOUND }

-- Verify the first and last valid positions and the first out-of-range position
-- for IPv6 and 512-bit integers in both short-circuit modes.
-- An all-ones IPv6 value avoids assumptions about the byte order of its UInt128 cast.
SELECT
    p,
    if(p < 128, bitTest(toIPv6('ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff'), p), 0),
    if(p < 512, bitTest(toInt512(-1), p), 0),
    if(p < 512, bitTest(toUInt512(1), p), 0)
FROM (SELECT arrayJoin([toUInt64(0), 127, 128, 511, 512]) AS p)
ORDER BY p
SETTINGS short_circuit_function_evaluation = 'enable';

SELECT
    p,
    if(p < 128, bitTest(toIPv6('ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff'), p), 0),
    if(p < 512, bitTest(toInt512(-1), p), 0),
    if(p < 512, bitTest(toUInt512(1), p), 0)
FROM (SELECT arrayJoin([toUInt64(0), 127, 128, 511, 512]) AS p)
ORDER BY p
SETTINGS short_circuit_function_evaluation = 'force_enable';

-- A conditional aggregate rewrite must not evaluate excluded out-of-range positions.
SELECT sum(if(p < 512, bitTest(toUInt512(1), p), 0))
FROM (SELECT number * 512 AS p FROM numbers(2))
SETTINGS optimize_rewrite_aggregate_function_with_if = 1, optimize_rewrite_sum_if_to_count_if = 0;

-- Wide values with a non-constant bit position should short-circuit at the 512-bit boundary.
SELECT if(p < 512, bitTestAll(toUInt512(1), p), 0)
FROM (SELECT number * 512 AS p FROM numbers(2)) ORDER BY p;

SELECT if(p < 512, bitTestAny(toInt512(-1), p), 0)
FROM (SELECT number * 512 AS p FROM numbers(2)) ORDER BY p
SETTINGS short_circuit_function_evaluation = 'force_enable';
