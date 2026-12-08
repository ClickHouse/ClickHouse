-- Arithmetic that can wrap around, throw or give `nan` is not moved out of `min`, `max` and `avg`:
-- every query below, up to the last section, must return what it returns with `optimize_arithmetic_operations_in_aggregate_functions = 0`.

SET optimize_arithmetic_operations_in_aggregate_functions = 1;

DROP TABLE IF EXISTS t_i;
DROP TABLE IF EXISTS t_pm;
DROP TABLE IF EXISTS t_avg;
DROP TABLE IF EXISTS t_u;
DROP TABLE IF EXISTS t_bounds;
DROP TABLE IF EXISTS t_avg_sum;

-- The examples of the issue.
CREATE TABLE t_i (a Int64) ENGINE = Memory;
INSERT INTO t_i VALUES (4611686018427387904), (5);
SELECT min(a * 2), max(a * 2) FROM t_i;
SELECT min(a * 2), max(a * 2) FROM t_i SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;

CREATE TABLE t_pm (a Int64) ENGINE = Memory;
INSERT INTO t_pm VALUES (9223372036854775807), (0);
SELECT min(a + 1), max(a - 1) FROM t_pm;
SELECT min(a + 1), max(a - 1) FROM t_pm SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;

CREATE TABLE t_avg (a Int64) ENGINE = Memory;
INSERT INTO t_avg VALUES (-9223372036854775808);
SELECT avg(-1 * a) FROM t_avg;
SELECT avg(-1 * a) FROM t_avg SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;

CREATE TABLE t_u (a UInt64) ENGINE = Memory;
INSERT INTO t_u VALUES (18446744073709551615);
SELECT avg(a + 1) FROM t_u;
SELECT avg(a + 1) FROM t_u SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;

-- The bounds of each type, and a small value.
CREATE TABLE t_bounds
(
    i64 Int64, u64 UInt64, i32 Int32, i128 Int128, n Nullable(Int64),
    d Date, d32 Date32, dt DateTime('UTC')
)
ENGINE = Memory;
INSERT INTO t_bounds VALUES
    (-9223372036854775808, 18446744073709551615, 2147483647, toInt128('170141183460469231731687303715884105727'),
     -9223372036854775808, '2149-06-06', '2299-12-31', '2106-02-07 06:28:15'),
    (0, 0, -1, 5, 0, '2000-01-01', '1900-01-01', '2000-01-01 00:00:00');

SELECT max(-1 * i64), min(i64 * -1), min(1 - u64), max(u64 - 1), min(n - 1), max(i128 * 2) FROM t_bounds;
SELECT max(-1 * i64), min(i64 * -1), min(1 - u64), max(u64 - 1), min(n - 1), max(i128 * 2) FROM t_bounds
SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;

SELECT max(lc + 1) FROM (SELECT toLowCardinality(u64) AS lc FROM t_bounds);
SELECT max(lc + 1) FROM (SELECT toLowCardinality(u64) AS lc FROM t_bounds) SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;

-- A typed `NULL` constant.
SELECT min(i64 + CAST(NULL AS Nullable(Int64))), max(CAST(NULL AS Nullable(Int64)) - i64) FROM t_bounds;
SELECT min(i64 + CAST(NULL AS Nullable(Int64))), max(CAST(NULL AS Nullable(Int64)) - i64) FROM t_bounds
SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;

-- A narrow integer is widened, but not enough for this constant.
SELECT min(i32 + 9223372036854775807), max(i32 + 9223372036854775807) FROM t_bounds;
SELECT min(i32 + 9223372036854775807), max(i32 + 9223372036854775807) FROM t_bounds
SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;

-- Out of `sum` and `avg`, the integer sum of `a` would overflow where the sum of the expression does not.
CREATE TABLE t_avg_sum (a Int64) ENGINE = Memory;
INSERT INTO t_avg_sum VALUES (4611686018427387904), (4611686018427387904);
SELECT avg(-1 * a), avg(a - 4611686018427387904), avg(a * toInt128(1)), avg(a + toInt128(0)), sum(a * toInt128(2)) FROM t_avg_sum;
SELECT avg(-1 * a), avg(a - 4611686018427387904), avg(a * toInt128(1)), avg(a + toInt128(0)), sum(a * toInt128(2)) FROM t_avg_sum
SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;

-- A constant that does not fit the `Int64` result wraps around on every row.
SELECT avg(x + 18446744073709551615), avg(18446744073709551615 - x) FROM values('x Int8', (-128), (127), (0), (5));
SELECT avg(x + 18446744073709551615), avg(18446744073709551615 - x) FROM values('x Int8', (-128), (127), (0), (5))
SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;

SELECT min(d + 1), max(d + INTERVAL 1 MONTH), min(d32 + 2147483647), min(dt + INTERVAL 1 HOUR), min(dt + toTime('01:00:00')) FROM t_bounds;
SELECT min(d + 1), max(d + INTERVAL 1 MONTH), min(d32 + 2147483647), min(dt + INTERVAL 1 HOUR), min(dt + toTime('01:00:00')) FROM t_bounds
SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;

SELECT min(i - INTERVAL 1 SECOND), max(i - INTERVAL 1 SECOND) FROM (SELECT toIntervalSecond(i64) AS i FROM t_bounds);
SELECT min(i - INTERVAL 1 SECOND), max(i - INTERVAL 1 SECOND) FROM (SELECT toIntervalSecond(i64) AS i FROM t_bounds)
SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;

-- A non-finite constant: `-inf + inf` is `nan`.
SELECT min(x + inf), max(x - inf), min(inf - x) FROM values('x Float64', (-inf), (1), (inf));
SELECT min(x + inf), max(x - inf), min(inf - x) FROM values('x Float64', (-inf), (1), (inf))
SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;

-- The checked arithmetic of a `DateTime64` throws on overflow, also when the row is not the minimum.
SELECT min(x + 1) FROM values('x DateTime64(9, \'UTC\')', ('2262-04-11 23:47:16.854775807'), ('2000-01-01 00:00:00')); -- { serverError DECIMAL_OVERFLOW }
SELECT min(x + 1) FROM values('x DateTime64(9, \'UTC\')', ('2262-04-11 23:47:16.854775807'), ('2000-01-01 00:00:00'))
SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0; -- { serverError DECIMAL_OVERFLOW }

-- Still moved out of the aggregate: arithmetic that cannot overflow, with a float, in `sum`, and an integer `x * c` in `avg`.
-- `avg` keeps an integer `x + c`, `x - c` and `-1 * x` inside: over more than 2^32 rows, the sum of `x` can overflow where theirs does not.
SELECT
    explain LIKE '%multiply(min(__table1.i32), 2)%',
    explain LIKE '%plus(max(__table1.i32), 1)%',
    explain LIKE '%multiply(min(__table1.i64), 2.5)%',
    explain LIKE '%multiply(sum(__table1.i64), 2)%',
    explain LIKE '%min(multiply(__table1.i64, 2))%',
    explain LIKE '%multiply(avg(__table1.i32), 3)%',
    explain LIKE '%avg(minus(__table1.i32, 3))%',
    explain LIKE '%avg(plus(__table1.i32, 3))%',
    explain LIKE '%avg(multiply(-1, __table1.i32))%',
    explain LIKE '%multiply(avg(__table1.u64), 2)%',
    explain LIKE '%min(plus(__table1.i32, 9223372036854775807))%',
    explain LIKE '%min(plus(__table1.d, 1))%'
FROM (EXPLAIN SYNTAX run_query_tree_passes = 1
    SELECT min(i32 * 2), max(i32 + 1), min(i64 * 2.5), sum(i64 * 2), min(i64 * 2), avg(i32 * 3), avg(i32 - 3), avg(i32 + 3), avg(-1 * i32),
        avg(u64 * 2), min(i32 + 9223372036854775807), min(d + 1)
    FROM t_bounds);

-- Moved out of `avg`, `x * c` gives the exact mean where the expression or its integer sum overflows.
SELECT avg(x * 4000000000) FROM values('x Int32', (2000000000), (2000000000));
SELECT avg(x * 4000000000) FROM values('x Int32', (2000000000), (2000000000)) SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;
SELECT avg(x * 2) FROM values('x UInt64', (9223372036854775808), (0));
SELECT avg(x * 2) FROM values('x UInt64', (9223372036854775808), (0)) SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;

DROP TABLE t_i;
DROP TABLE t_pm;
DROP TABLE t_avg;
DROP TABLE t_u;
DROP TABLE t_bounds;
DROP TABLE t_avg_sum;
