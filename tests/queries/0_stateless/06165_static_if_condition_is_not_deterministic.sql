-- The condition of `staticIf` is a constant, but a constant from a function that is not deterministic
-- is calculated anew by every analysis of the query. A query that is analyzed without execution
-- (for the structure of a view or of a table created from a query) is analyzed again when it is executed,
-- so `staticIf` could choose `UInt8` for the structure and `UInt64` for the data, and 1000 would be stored as 232.
-- Such a condition is an exception there. A query that is executed is analyzed once, and it has no such restriction.

SELECT '-- The query that is executed';
SELECT staticIf(randConstant() % 2 = 0, toUInt64(1000), toUInt64(1000)) AS x, toTypeName(x);
SELECT staticIf(now() > '2000-01-01 00:00:00', toUInt64(1000), 'text') AS x, toTypeName(x);
SELECT staticIf(hasColumnInTable('system', 'one', 'dummy'), dummy, 'text') AS x, toTypeName(x), staticIf(hasColumnInTable('system', 'one', 'nonexistent'), nonexistent, 'text') AS y, toTypeName(y) FROM system.one;
SELECT staticIf(currentDatabase() = '', 'text', toUInt64(1000)) AS x, toTypeName(x);
SELECT 0 AND staticIf(randConstant() % 2 = 0, 1, 1) AS x, toTypeName(x);
DROP TABLE IF EXISTS static_if_not_deterministic;
CREATE TABLE static_if_not_deterministic (x UInt64) ENGINE = Memory;
INSERT INTO static_if_not_deterministic SELECT staticIf(randConstant() % 2 = 0, toUInt64(1000), toUInt64(1000));
SELECT * FROM static_if_not_deterministic;
DROP TABLE static_if_not_deterministic;

SELECT '-- The structure of a table created from a query';
CREATE TABLE static_if_not_deterministic ENGINE = Memory AS SELECT staticIf(randConstant() % 2 = 0, toUInt64(1000), toUInt8(42)) AS x; -- { serverError BAD_ARGUMENTS }
CREATE TABLE static_if_not_deterministic ENGINE = Memory AS SELECT staticIf(now() % 2 = 0, toUInt64(1000), toUInt8(42)) AS x; -- { serverError BAD_ARGUMENTS }
CREATE TABLE static_if_not_deterministic ENGINE = Memory AS SELECT staticIf(toUnixTimestamp64Nano(now64(9)) % 2 = 0, toUInt64(1000), toUInt8(42)) AS x; -- { serverError BAD_ARGUMENTS }
CREATE TABLE static_if_not_deterministic ENGINE = Memory AS WITH randConstant() % 2 = 0 AS condition SELECT staticIf(condition, toUInt64(1000), toUInt8(42)) AS x; -- { serverError BAD_ARGUMENTS }
CREATE TABLE static_if_not_deterministic ENGINE = Memory AS SELECT staticIf(hasColumnInTable('system', 'one', 'dummy'), toUInt64(1000), toUInt8(42)) AS x; -- { serverError BAD_ARGUMENTS }
CREATE TABLE static_if_not_deterministic ENGINE = Memory AS SELECT staticIf(currentDatabase() = '', toUInt8(42), toUInt64(1000)) AS x; -- { serverError BAD_ARGUMENTS }

SELECT '-- The structure of a view, of the table function, of a materialized view';
DROP VIEW IF EXISTS static_if_not_deterministic_view;
CREATE VIEW static_if_not_deterministic_view AS SELECT staticIf(randConstant() % 2 = 0, toUInt64(1000), toUInt8(42)) AS x; -- { serverError BAD_ARGUMENTS }
SELECT * FROM view(SELECT staticIf(randConstant() % 2 = 0, toUInt64(1000), toUInt8(42)) AS x); -- { serverError BAD_ARGUMENTS }
DROP TABLE IF EXISTS static_if_not_deterministic_source;
CREATE TABLE static_if_not_deterministic_source (k UInt8) ENGINE = Memory;
CREATE MATERIALIZED VIEW static_if_not_deterministic_view ENGINE = Memory AS SELECT staticIf(randConstant() % 2 = 0, toUInt64(1000), toUInt8(42)) AS x FROM static_if_not_deterministic_source; -- { serverError BAD_ARGUMENTS }
DROP TABLE static_if_not_deterministic_source;

SELECT '-- In an argument of `if` that is unreachable: the exception is not ignored';
CREATE VIEW static_if_not_deterministic_view AS SELECT if(0, staticIf(randConstant() % 2 = 0, toUInt64(1000), toUInt8(42)), toUInt8(42)) AS x; -- { serverError BAD_ARGUMENTS }
CREATE VIEW static_if_not_deterministic_view AS SELECT multiIf(0, staticIf(randConstant() % 2 = 0, toUInt64(1000), toUInt8(42)), toUInt8(42)) AS x; -- { serverError BAD_ARGUMENTS }

SELECT '-- A condition that is deterministic is not restricted';
CREATE VIEW static_if_not_deterministic_view AS SELECT staticIf(toTypeName(dummy) = 'UInt8', toUInt64(1000), 'text') AS x, staticIf(match(toTypeName(dummy), '^String$'), 'text', toUInt16(1000)) AS y, now() > '2000-01-01 00:00:00' AS z FROM system.one;
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 'static_if_not_deterministic_view' ORDER BY position;
SELECT * FROM static_if_not_deterministic_view;
DROP VIEW static_if_not_deterministic_view;
