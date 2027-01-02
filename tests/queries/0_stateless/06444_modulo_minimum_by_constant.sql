-- https://github.com/ClickHouse/ClickHouse/issues/125522
-- `modulo` of a column by a constant has its own loop, which must give the same results as the loop over two columns:
-- `materialize` makes the divisor a column. The remainder of -2147483648 by 2147483648 is 0, although the divisor does not fit in `Int32`.

SET allow_suspicious_low_cardinality_types = 1;

DROP TABLE IF EXISTS t_modulo;
CREATE TABLE t_modulo (x Int32, n Nullable(Int32), l LowCardinality(Int32)) ENGINE = Memory;
INSERT INTO t_modulo SELECT arrayJoin([-2147483648, -2147483647, -1, 0, 2147483647]) AS v, v, v;
INSERT INTO t_modulo VALUES (1, NULL, 1);

SELECT '-- constant divisor, then the same divisor as a column';
SELECT x,
    x % toInt64(2147483647), x % materialize(toInt64(2147483647)),
    x % toInt64(2147483648), x % materialize(toInt64(2147483648)),
    x % toInt64(2147483649), x % materialize(toInt64(2147483649)),
    x % toInt64(-2147483648), x % materialize(toInt64(-2147483648)),
    x % toInt64(-2147483649), x % materialize(toInt64(-2147483649))
FROM t_modulo ORDER BY x;

SELECT '-- moduloLegacy';
SELECT x, moduloLegacy(x, toInt64(2147483648)), moduloLegacy(x, materialize(toInt64(2147483648))), moduloLegacy(x, toInt64(2147483649)) FROM t_modulo ORDER BY x;

SELECT '-- Nullable and LowCardinality';
SELECT n, n % toInt64(2147483648), n % materialize(toInt64(2147483648)), n % toInt64(2147483649) FROM t_modulo ORDER BY n;
SELECT l, l % toInt64(2147483648), l % materialize(toInt64(2147483648)), l % toInt64(2147483649) FROM t_modulo ORDER BY l;
SELECT x, x % toNullable(toInt64(2147483648)) FROM t_modulo ORDER BY x;

DROP TABLE t_modulo;

SELECT '-- constant dividend';
SELECT
    toInt32(-2147483648) % toInt64(2147483648), toInt32(-2147483648) % materialize(toInt64(2147483648)),
    toInt32(-2147483648) % toInt64(2147483649), toInt32(-2147483648) % materialize(toInt64(2147483649)),
    toInt32(-2147483647) % toInt64(2147483648), toInt32(-2147483647) % materialize(toInt64(2147483648));

SELECT '-- narrower types';
SELECT x, x % toInt16(127), x % toInt16(128), x % materialize(toInt16(128)), x % toInt16(129), x % toInt16(-128), x % toInt16(-129)
FROM (SELECT materialize(toInt8(arrayJoin([-128, -127, -1, 0, 127]))) AS x) ORDER BY x;
SELECT x, x % toInt32(32767), x % toInt32(32768), x % materialize(toInt32(32768)), x % toInt32(32769), x % toInt32(-32768), x % toInt32(-32769)
FROM (SELECT materialize(toInt16(arrayJoin([-32768, -32767, -1, 0, 32767]))) AS x) ORDER BY x;

SELECT '-- filter on a key column';
DROP TABLE IF EXISTS t_modulo_key;
CREATE TABLE t_modulo_key (x Int32) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_modulo_key VALUES (-2147483648), (-2147483647), (-1), (0), (2147483647);
SELECT x FROM t_modulo_key WHERE x % toInt64(2147483648) = 0 ORDER BY x;
SELECT x FROM t_modulo_key WHERE x % materialize(toInt64(2147483648)) = 0 ORDER BY x;
SELECT x FROM t_modulo_key WHERE x % toInt64(2147483649) = 0 ORDER BY x;
DROP TABLE t_modulo_key;
