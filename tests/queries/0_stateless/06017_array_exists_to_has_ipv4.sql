-- arrayExists over an IPv4 element and a numeric needle must not be rewritten to has(),
-- which compares the Fields of a constant array and cannot compare IPv4 with a number.

SET enable_analyzer = 1;
SET optimize_rewrite_array_exists_to_has = 1;

SELECT arrayExists(x -> x = CAST(2130706433 AS UInt32), [CAST('127.0.0.1' AS IPv4)]);
SELECT arrayExists(x -> CAST(2130706433 AS UInt32) = x, [CAST('127.0.0.1' AS IPv4)]);
SELECT arrayExists(x -> x = toUInt8(1), [toIPv4('0.0.0.1')]);
SELECT arrayExists(x -> x = toUInt64(2130706433), [toIPv4('127.0.0.1')]);
SELECT arrayExists(x -> x = toUInt64(2130706433 + 4294967296), [toIPv4('127.0.0.1')]);
SELECT arrayExists(x -> x = toNullable(toUInt32(2130706433)), [toIPv4('127.0.0.1')]);
SELECT arrayExists(x -> x = toUInt32(2130706433), [toIPv4('127.0.0.1'), NULL]);
SELECT arrayExists(x -> x = toIPv4('127.0.0.1'), [toUInt32(2130706433)]);

-- Inside a tuple, array or map the constant has() returned 0 instead of throwing.
SELECT arrayExists(x -> x = (1, toUInt32(1)), [(1, toIPv4('0.0.0.1'))]);
SELECT arrayExists(x -> x = [toUInt32(1)], [[toIPv4('0.0.0.1')]]);
SELECT arrayExists(x -> x = map(toUInt32(1), 1), [map(toIPv4('0.0.0.1'), 1)]);

-- A column array and an IPv4 needle.
DROP TABLE IF EXISTS t_06017;
CREATE TABLE t_06017 (arr Array(IPv4)) ENGINE = Memory;
INSERT INTO t_06017 VALUES (['127.0.0.1']), (['1.2.3.4']);
SELECT arrayExists(x -> x = toUInt32(2130706433), arr) FROM t_06017;
SELECT arrayExists(x -> x = toIPv4('1.2.3.4'), arr) FROM t_06017;
DROP TABLE t_06017;

-- INSERT ... SELECT failed the same way.
DROP TABLE IF EXISTS t_06017_dst;
CREATE TABLE t_06017_dst (v UInt8) ENGINE = Memory;
INSERT INTO t_06017_dst SELECT arrayExists(x -> x = toUInt32(16909060), [toIPv4('1.2.3.4')]);
SELECT * FROM t_06017_dst;
DROP TABLE t_06017_dst;

-- The same values carried by Dynamic or Variant.
DROP TABLE IF EXISTS t_06017_dynamic;
CREATE TABLE t_06017_dynamic (arr Array(Dynamic)) ENGINE = Memory;
INSERT INTO t_06017_dynamic SELECT CAST([toIPv4('0.0.0.1')] AS Array(Dynamic));
SELECT arrayExists(x -> x = toUInt32(1), arr) FROM t_06017_dynamic;
DROP TABLE t_06017_dynamic;

SELECT arrayExists(x -> x = toUInt32(1), CAST([toIPv4('0.0.0.1')] AS Array(Dynamic)));
SELECT arrayExists(x -> x = (1, toUInt32(1)), CAST([(1, toIPv4('0.0.0.1'))] AS Array(Tuple(UInt8, Dynamic))));

SET allow_suspicious_variant_types = 1;
DROP TABLE IF EXISTS t_06017_variant;
CREATE TABLE t_06017_variant (arr Array(Variant(IPv4, UInt32))) ENGINE = Memory;
INSERT INTO t_06017_variant SELECT [CAST(toIPv4('0.0.0.1') AS Variant(IPv4, UInt32))];
SELECT arrayExists(x -> x = CAST(toUInt32(1) AS Variant(IPv4, UInt32)), arr) FROM t_06017_variant;
DROP TABLE t_06017_variant;

-- Any pair that is not equal or native numbers is compared by raw Fields in a constant array.
SELECT arrayExists(x -> x = (1, toDecimal32(1, 2)), [(1, toInt32(1))]);
SELECT arrayExists(x -> x = (1, 1), [(1, toUInt128(1))]);
SELECT arrayExists(x -> x = (1, toDate('2020-01-01')), [(1, toDateTime('2020-01-01 00:00:00', 'UTC'))]);
SELECT arrayExists(x -> x = (1, toDate32('2020-01-01')), [(1, toDate('2020-01-01'))]);
SELECT arrayExists(x -> x = (1, toDateTime64('2020-01-01 00:00:00', 3, 'UTC')), [(1, toDateTime('2020-01-01 00:00:00', 'UTC'))]);
SELECT arrayExists(x -> x = (1, 'a'), [(1, CAST('a' AS Enum8('a' = 1)))]);
SELECT arrayExists(x -> x = [toDecimal32(1, 2)], [[toInt32(1)]]);
SELECT arrayExists(x -> x = (1, toUInt32(1)), arr) FROM (SELECT [(1, toIPv4('0.0.0.1'))] AS arr);
SELECT arrayExists(x -> x = (toUInt8(1), 2), [(toInt64(1), toUInt16(2))]);
