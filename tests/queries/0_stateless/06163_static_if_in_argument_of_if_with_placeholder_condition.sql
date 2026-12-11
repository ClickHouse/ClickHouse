-- An argument of `if` or `multiIf` that is unreachable by a constant condition is allowed to be invalid:
-- the exception of its analysis is ignored, and the function is replaced by the other argument.
-- In a query that is analyzed without execution, the condition can be a placeholder of a scalar subquery,
-- and the argument only looks unreachable. The restriction of `staticIf` (it cannot be used along with a subquery
-- that is not executed) is an exception of such an analysis only, so it must not be ignored there:
-- otherwise the table would get the type of the other argument, and 1000 would be stored as 232 in `UInt8`.

SELECT '-- The query that is executed';
SELECT if((SELECT number = 0 FROM numbers(1)), staticIf(1, toUInt64(1000), 'text'), toUInt8(42)) AS x, toTypeName(x);
SELECT if((SELECT number = 1 FROM numbers(1)), staticIf(1, toUInt64(1000), 'text'), toUInt8(42)) AS x, toTypeName(x);
SELECT multiIf((SELECT number = 0 FROM numbers(1)), staticIf(1, toUInt64(1000), 'text'), toUInt8(42)) AS x, toTypeName(x);
SELECT multiIf((SELECT number = 1 FROM numbers(1)), toUInt8(42), (SELECT number = 0 FROM numbers(1)), staticIf(1, toUInt64(1000), 'text'), toUInt8(43)) AS x, toTypeName(x);
SELECT staticIf(1, 42, 'text') AS s, if(0, (SELECT 1000), toUInt8(42)) AS x, toTypeName(x);
SELECT x, toTypeName(x) FROM view(SELECT if(1, staticIf(1, toUInt64(1000), 'text'), toUInt8(42)) AS x);

SELECT '-- The structure of a table created from a query';
DROP TABLE IF EXISTS static_if_in_argument;
CREATE TABLE static_if_in_argument ENGINE = Memory AS SELECT if((SELECT number = 0 FROM numbers(1)), staticIf(1, toUInt64(1000), 'text'), toUInt8(42)) AS x; -- { serverError BAD_ARGUMENTS }
CREATE TABLE static_if_in_argument ENGINE = Memory AS SELECT if((SELECT number = 1 FROM numbers(1)), toUInt8(42), staticIf(1, toUInt64(1000), 'text')) AS x; -- { serverError BAD_ARGUMENTS }
CREATE TABLE static_if_in_argument ENGINE = Memory AS SELECT multiIf((SELECT number = 0 FROM numbers(1)), staticIf(1, toUInt64(1000), 'text'), toUInt8(42)) AS x; -- { serverError BAD_ARGUMENTS }
CREATE TABLE static_if_in_argument ENGINE = Memory AS SELECT multiIf((SELECT number = 1 FROM numbers(1)), toUInt8(42), (SELECT number = 0 FROM numbers(1)), staticIf(1, toUInt64(1000), 'text'), toUInt8(43)) AS x; -- { serverError BAD_ARGUMENTS }
CREATE TABLE static_if_in_argument ENGINE = Memory AS SELECT if((SELECT number = 0 FROM numbers(1)), if((SELECT number = 0 FROM numbers(1)), staticIf(1, toUInt64(1000), 'text'), toUInt8(41)), toUInt8(42)) AS x; -- { serverError BAD_ARGUMENTS }
CREATE TABLE static_if_in_argument ENGINE = Memory AS SELECT if(EXISTS (SELECT 1), toUInt8(42), staticIf(1, toUInt64(1000), 'text')) AS x SETTINGS execute_exists_as_scalar_subquery = 1; -- { serverError BAD_ARGUMENTS }

SELECT '-- The structure of a view, of the table function, of a materialized view';
DROP VIEW IF EXISTS static_if_in_argument_view;
CREATE VIEW static_if_in_argument_view AS SELECT if((SELECT number = 0 FROM numbers(1)), staticIf(1, toUInt64(1000), 'text'), toUInt8(42)) AS x; -- { serverError BAD_ARGUMENTS }
CREATE VIEW static_if_in_argument_view AS SELECT multiIf((SELECT number = 0 FROM numbers(1)), staticIf(1, toUInt64(1000), 'text'), toUInt8(42)) AS x; -- { serverError BAD_ARGUMENTS }
SELECT * FROM view(SELECT if((SELECT number = 0 FROM numbers(1)), staticIf(1, toUInt64(1000), 'text'), toUInt8(42)) AS x); -- { serverError BAD_ARGUMENTS }
SELECT * FROM view(SELECT multiIf((SELECT number = 0 FROM numbers(1)), staticIf(1, toUInt64(1000), 'text'), toUInt8(42)) AS x); -- { serverError BAD_ARGUMENTS }
DROP TABLE IF EXISTS static_if_in_argument_source;
CREATE TABLE static_if_in_argument_source (k UInt8) ENGINE = Memory;
CREATE MATERIALIZED VIEW static_if_in_argument_view ENGINE = Memory AS SELECT if((SELECT number = 0 FROM numbers(1)), staticIf(1, toUInt64(1000), 'text'), toUInt8(42)) AS x FROM static_if_in_argument_source; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW static_if_in_argument_view ENGINE = Memory AS SELECT multiIf((SELECT number = 0 FROM numbers(1)), staticIf(1, toUInt64(1000), 'text'), toUInt8(42)) AS x FROM static_if_in_argument_source; -- { serverError BAD_ARGUMENTS }
SELECT '-- A materialized view with a target table: nothing can be inserted through it with a wrong type';
CREATE TABLE static_if_in_argument (x UInt8) ENGINE = Memory;
CREATE MATERIALIZED VIEW static_if_in_argument_view TO static_if_in_argument AS SELECT if((SELECT number = 0 FROM numbers(1)), staticIf(1, toUInt64(1000), 'text'), toUInt8(42)) AS x FROM static_if_in_argument_source; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW static_if_in_argument_view TO static_if_in_argument AS SELECT multiIf((SELECT number = 0 FROM numbers(1)), staticIf(1, toUInt64(1000), 'text'), toUInt8(42)) AS x FROM static_if_in_argument_source; -- { serverError BAD_ARGUMENTS }
INSERT INTO static_if_in_argument_source VALUES (1);
SELECT count() FROM static_if_in_argument;
DROP TABLE static_if_in_argument;
DROP TABLE static_if_in_argument_source;

SELECT '-- In the other order: the subquery is in the argument that looks unreachable';
CREATE VIEW static_if_in_argument_view AS SELECT staticIf(1, 42, 'text') AS s, if(0, (SELECT 1000), toUInt8(42)) AS x; -- { serverError BAD_ARGUMENTS }
CREATE VIEW static_if_in_argument_view AS SELECT staticIf(1, 42, 'text') AS s, multiIf(0, (SELECT 1000), toUInt8(42)) AS x; -- { serverError BAD_ARGUMENTS }
CREATE VIEW static_if_in_argument_view AS SELECT staticIf(1, 42, 'text') AS s, if(0, EXISTS (SELECT 1), toUInt8(42)) AS x SETTINGS execute_exists_as_scalar_subquery = 1; -- { serverError BAD_ARGUMENTS }

SELECT '-- An argument that is invalid for another reason is still allowed, and `staticIf` without a subquery is not restricted';
CREATE VIEW static_if_in_argument_view AS SELECT if(1, staticIf(1, toUInt64(1000), 'text'), nonexistent) AS x, multiIf(0, nonexistent, staticIf(0, 'text', toUInt16(1000))) AS y, if(0, staticIf(1, nonexistent, 1), toUInt8(42)) AS z;
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 'static_if_in_argument_view' ORDER BY position;
SELECT * FROM static_if_in_argument_view;
DROP VIEW static_if_in_argument_view;
