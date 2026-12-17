-- An expression of `INSERT ... VALUES` with the set of `IN` is calculated without a template: the template would
-- give a wider type to the other literals, and `bitNot(0)` would be `bitNot(toUInt64(0))`.
DROP TABLE IF EXISTS t_06254;
CREATE TABLE t_06254 (s UInt64) ENGINE = Memory;
INSERT INTO t_06254 VALUES (bitNot(0) + toUInt64(1 IN (1, 2)));
INSERT INTO t_06254 VALUES (bitNot(0) + toUInt64(1 IN (1, 2))), (bitNot(0) + toUInt64(3 IN (1, 2)));
SELECT s FROM t_06254 ORDER BY s;
DROP TABLE t_06254;

-- An `if` with a constant condition is replaced with its branch also when it is spelled in another case.
DROP TABLE IF EXISTS t_06254_if;
CREATE TABLE t_06254_if (a Array(UInt64)) ENGINE = Memory;
INSERT INTO t_06254_if VALUES (arrayMap(x -> IF(toInt8(1), x, x + 1), [1]));
INSERT INTO t_06254_if VALUES (arrayMap(x -> If(toInt8(0), x, x + 1), [1]));
SELECT a FROM t_06254_if ORDER BY a;
DROP TABLE t_06254_if;

DROP TABLE IF EXISTS t_06254_dst;
CREATE TABLE t_06254_dst (a UInt64, b UInt64) ENGINE = Remote('127.0.0.{1,2}:19999', 'default', 'unused', 'default', '', IF(toInt8(1), a, b));
DROP TABLE t_06254_dst;
SELECT 'ok';
