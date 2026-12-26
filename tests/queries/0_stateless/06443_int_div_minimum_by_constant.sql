-- https://github.com/ClickHouse/ClickHouse/issues/125522
-- `intDiv` of a column by a constant has its own loop, which must give the same results as the loop over two columns:
-- `materialize` makes the divisor a column. -2147483648 divided by 2147483648 is -1, although the divisor does not fit in `Int32`.

SET allow_suspicious_low_cardinality_types = 1;

DROP TABLE IF EXISTS t_int_div;
CREATE TABLE t_int_div (x Int32, n Nullable(Int32), l LowCardinality(Int32)) ENGINE = Memory;
INSERT INTO t_int_div SELECT arrayJoin([-2147483648, -2147483647, -1, 0, 2147483647]) AS v, v, v;
INSERT INTO t_int_div VALUES (1, NULL, 1);

SELECT '-- constant divisor, then the same divisor as a column';
SELECT x,
    intDiv(x, toInt64(2147483647)), intDiv(x, materialize(toInt64(2147483647))),
    intDiv(x, toInt64(2147483648)), intDiv(x, materialize(toInt64(2147483648))),
    intDiv(x, toInt64(2147483649)), intDiv(x, materialize(toInt64(2147483649))),
    intDiv(x, toInt64(-2147483648)), intDiv(x, materialize(toInt64(-2147483648))),
    intDiv(x, toInt64(-2147483649)), intDiv(x, materialize(toInt64(-2147483649)))
FROM t_int_div ORDER BY x;

SELECT '-- Nullable and LowCardinality';
SELECT n, intDiv(n, toInt64(2147483648)), intDiv(n, materialize(toInt64(2147483648))), intDiv(n, toInt64(2147483649)) FROM t_int_div ORDER BY n;
SELECT l, intDiv(l, toInt64(2147483648)), intDiv(l, materialize(toInt64(2147483648))), intDiv(l, toInt64(2147483649)) FROM t_int_div ORDER BY l;
SELECT x, intDiv(x, toNullable(toInt64(2147483648))) FROM t_int_div ORDER BY x;

SELECT '-- constant dividend';
SELECT
    intDiv(toInt32(-2147483648), toInt64(2147483648)), intDiv(toInt32(-2147483648), materialize(toInt64(2147483648))),
    intDiv(toInt32(-2147483648), toInt64(2147483649)), intDiv(toInt32(-2147483648), materialize(toInt64(2147483649))),
    intDiv(toInt32(-2147483647), toInt64(2147483648)), intDiv(toInt32(-2147483647), materialize(toInt64(2147483648)));

SELECT '-- exact division';
SELECT x, x / toInt64(2147483648), x / materialize(toInt64(2147483648)) FROM t_int_div ORDER BY x
SETTINGS sql_compatible_division_for_integers = 1;

DROP TABLE t_int_div;

SELECT '-- narrower types';
SELECT x, intDiv(x, toInt16(127)), intDiv(x, toInt16(128)), intDiv(x, materialize(toInt16(128))), intDiv(x, toInt16(129)), intDiv(x, toInt16(-128)), intDiv(x, toInt16(-129))
FROM (SELECT materialize(toInt8(arrayJoin([-128, -127, -1, 0, 127]))) AS x) ORDER BY x;
SELECT x, intDiv(x, toInt32(32767)), intDiv(x, toInt32(32768)), intDiv(x, materialize(toInt32(32768))), intDiv(x, toInt32(32769)), intDiv(x, toInt32(-32768)), intDiv(x, toInt32(-32769))
FROM (SELECT materialize(toInt16(arrayJoin([-32768, -32767, -1, 0, 32767]))) AS x) ORDER BY x;

SELECT '-- primary key analysis computes the quotient of the key by the constant loop';
DROP TABLE IF EXISTS t_int_div_key;
CREATE TABLE t_int_div_key (x Int32) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_int_div_key VALUES (-2147483648), (-2147483647), (-1), (0), (2147483647);
SELECT x FROM t_int_div_key WHERE intDiv(x, toInt64(2147483648)) = -1;
SELECT x FROM t_int_div_key WHERE intDiv(x, materialize(toInt64(2147483648))) = -1;
SELECT count() FROM t_int_div_key WHERE intDiv(x, toInt64(2147483649)) = -1;
DROP TABLE t_int_div_key;
