-- The function `staticIf` chooses one of two expressions during the analysis of the query.

SELECT '-- The types of the expressions are not unified';
SELECT staticIf(1, 1, 'text') AS a, toTypeName(a), staticIf(0, 1, 'text') AS b, toTypeName(b);
SELECT staticIf(1, toUInt8(1), toUInt64(2)) AS a, toTypeName(a), if(1, toUInt8(1), toUInt64(2)) AS b, toTypeName(b);

SELECT '-- NULL is false, Bool and Nullable conditions';
SELECT staticIf(NULL, 1, 'text'), staticIf(true, 1, 'text'), staticIf(false, 1, 'text'), staticIf(toNullable(1), 1, 'text'), staticIf(2, 1, 'text');

SELECT '-- The other expression is not analyzed';
SELECT staticIf(1, 1, non_existing_column), staticIf(0, non_existing_function(1), 2), staticIf(0, 'text' = 1, 3), staticIf(1, 4, throwIf(1));

SELECT '-- The chosen expression is analyzed';
SELECT staticIf(1, non_existing_column, 1); -- { serverError UNKNOWN_IDENTIFIER }
SELECT staticIf(0, 1, 'text' = 1); -- { serverError TYPE_MISMATCH }

SELECT '-- The condition must be a constant';
SELECT staticIf(number, 1, 2) FROM numbers(1); -- { serverError ILLEGAL_COLUMN }
SELECT staticIf('text', 1, 2); -- { serverError ILLEGAL_COLUMN }
SELECT staticIf(1.5, 1, 2); -- { serverError ILLEGAL_COLUMN }
SELECT staticIf(1, 2); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT staticIf(1, 2, 3, 4); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT staticIf(); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

SELECT '-- Nested, with aliases, in a lambda';
SELECT staticIf(0, 'a', staticIf(1, 'b', 'c')), staticIf(1, staticIf(0, 'a', 'b'), non_existing_column);
SELECT staticIf(1, number + 1, 'text') AS x, x * 2 FROM numbers(3) ORDER BY x;
SELECT x, toTypeName(x) FROM (SELECT staticIf(0, number, 'text') AS x FROM numbers(2));
SELECT arrayMap(x -> staticIf(toTypeName(x) = 'String', concat(x, '!'), x + 1), [1, 2]),
       arrayMap(x -> staticIf(toTypeName(x) = 'String', concat(x, '!'), x + 1), ['1', '2']);

DROP TABLE IF EXISTS static_if;
CREATE TABLE static_if (k UInt32, s String, n Nullable(Int64)) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 100;
INSERT INTO static_if SELECT number, toString(number), if(number % 2 = 0, number, NULL) FROM numbers(10000);

SELECT '-- A comparison by the type of a column';
SELECT count() FROM static_if WHERE staticIf(toTypeName(k) = 'String', k = '62', k = 62);
SELECT count() FROM static_if WHERE staticIf(toTypeName(s) = 'String', s = '62', s = 62);
SELECT countIf(staticIf(isNullable(n), n = 62, 0)), countIf(NOT staticIf(isNullable(n), n = 62, 0)), count() FROM static_if;

SELECT '-- The chosen comparison is used by the primary key';
SELECT count() FROM static_if WHERE staticIf(toTypeName(k) = 'String', k = '62', k = 62) SETTINGS force_primary_key = 1;
SELECT count() FROM static_if WHERE staticIf(match(toTypeName(k), '^U?Int'), k >= 100 AND k < 300, toFloat64OrNull(toString(k)) >= 100) AND NOT staticIf(1, k = 150, 0) SETTINGS force_primary_key = 1;
SELECT count() FROM static_if WHERE staticIf(0, k = 62, sipHash64(k) = 62) SETTINGS force_primary_key = 1; -- { serverError INDEX_NOT_USED }

SELECT '-- Only the chosen aggregate function is calculated';
SELECT staticIf(toTypeName(k) = 'UInt32', sum(k), sum(toFloat64OrNull(toString(k)))) AS x, toTypeName(x) FROM static_if;
SELECT staticIf(toTypeName(s) = 'UInt32', sum(s), sum(toFloat64OrNull(s))) AS x, toTypeName(x) FROM static_if;
SELECT DISTINCT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN SELECT staticIf(toTypeName(k) = 'UInt32', sum(k), sum(toFloat64OrNull(toString(k)))) FROM static_if) WHERE explain LIKE '%Aggregates:%';
SELECT k % 3 AS key, staticIf(1, count(), sum(k)) FROM static_if GROUP BY key ORDER BY key;

SELECT '-- In a distributed query';
SELECT staticIf(toTypeName(k) = 'UInt32', sum(k), sum(toFloat64OrNull(toString(k)))), countIf(staticIf(toTypeName(s) = 'String', s = '62', s = 62))
FROM remote('127.0.0.{1,2}', currentDatabase(), static_if);

SELECT '-- In a view';
DROP VIEW IF EXISTS static_if_view;
CREATE VIEW static_if_view AS SELECT k, staticIf(toTypeName(s) = 'String', length(s), s) AS l FROM static_if;
SELECT sum(l), toTypeName(any(l)) FROM static_if_view;
DROP VIEW static_if_view;

SELECT '-- In the expressions of a table, both expressions have to be valid';
DROP TABLE IF EXISTS static_if_defaults;
CREATE TABLE static_if_defaults (a UInt8, b String DEFAULT staticIf(1, 'x', 0), c UInt16 ALIAS staticIf(0, 'text', a + 1)) ENGINE = Memory;
INSERT INTO static_if_defaults (a) VALUES (1), (2);
SELECT a, b, c, toTypeName(c) FROM static_if_defaults ORDER BY a;
DROP TABLE static_if_defaults;

SELECT '-- A scalar subquery is executed while the query is analyzed, and the condition can use its result';
SELECT staticIf((SELECT number = 0 FROM numbers(1)), 42, 'text') AS x, toTypeName(x);
SELECT staticIf((SELECT number = 1 FROM numbers(1)), 42, 'text') AS x, toTypeName(x);
SELECT staticIf((SELECT 1) = 1 AND 1, 42, 'text') AS x, toTypeName(x);
SELECT staticIf(empty((SELECT [1, 2])), 42, 'text') AS x, toTypeName(x);
SELECT staticIf(EXISTS (SELECT 1), 42, 'text') AS x, toTypeName(x), staticIf(toColumnTypeName(EXISTS (SELECT 1)) = 'Const(UInt8)', 42, 'text') AS y, toTypeName(y) SETTINGS execute_exists_as_scalar_subquery = 1;
SELECT staticIf(0, 1, staticIf((SELECT 1), 42, 'text')) AS x, toTypeName(x);
WITH (SELECT 1) AS c SELECT c, staticIf(c + 1 > 0, 42, 'text') AS x, toTypeName(x);
WITH (x -> staticIf(x = 1, 42, 'text')) AS f SELECT f((SELECT 1)) AS x, toTypeName(x), f((SELECT 2)) AS y, toTypeName(y);
SELECT x, toTypeName(x) FROM (SELECT staticIf(multiIf((SELECT number = 0 FROM numbers(1)), 1, 1, 0, nonexistent), 42, 'text') AS x);
SELECT staticIf(1 IN (SELECT 1), 42, 'text'); -- { serverError ILLEGAL_COLUMN }

SELECT '-- Also the type of an expression or of a column that is calculated from its result';
SELECT r, toTypeName(r) FROM (SELECT staticIf(toTypeName(multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent)) = 'UInt64', 42, 'text') AS r FROM numbers(1));
SELECT staticIf(toTypeName(x) = 'UInt64', 42, 'text') AS r, toTypeName(r) FROM (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent) AS x FROM numbers(1));
SELECT staticIf(toTypeName(`x.1`) = 'UInt8', 42, 'text') AS r, toTypeName(r) FROM (SELECT untuple(multiIf((SELECT number = 0 FROM numbers(1)), tuple(1), 1, tuple('text'), nonexistent)) AS x);
SELECT staticIf(toTypeName(tuple(a.*)) = 'Tuple(UInt64)', 42, 'text') AS r, toTypeName(r) FROM (SELECT 0::UInt8 AS x) AS a JOIN (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 2, nonexistent) AS x FROM numbers(1)) AS b USING (x);
SELECT staticIf(toTypeName(tuple(* EXCEPT y)) = 'Tuple(Nullable(UInt8))', 42, 'text') AS r, toTypeName(r) FROM (SELECT (SELECT 1) AS x, 1 AS y);
SELECT arrayMap(x -> staticIf(toTypeName(x) = 'UInt8', x + 1, 'text'), (SELECT [1, 2]));
SELECT staticIf(toTypeName(x) = 'UInt8', x + 1, concat(x, '!')) AS y, toTypeName(y) FROM (SELECT (SELECT 'a') AS x);
WITH t AS MATERIALIZED (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent) AS x FROM numbers(1)) SELECT staticIf(toTypeName(x) = 'UInt64', 42, 'text') AS r, toTypeName(r) FROM t SETTINGS enable_materialized_cte = 1;
WITH RECURSIVE t AS (SELECT toUInt64(1) AS x UNION ALL SELECT staticIf(toTypeName(x) = 'UInt64', x + 1, x) FROM t WHERE x < 3) SELECT x, (SELECT 1) FROM t ORDER BY x;

SELECT '-- A logical expression with an early short circuit has the type of the chosen expression';
SELECT toTypeName(0 AND staticIf((SELECT 1), toNullable(1), 1)), toTypeName(0 AND staticIf((SELECT 0), toNullable(1), 1)), toTypeName(0 AND (SELECT 1) AND staticIf(1, 1, 'text'));
SELECT toTypeName(1 OR staticIf((SELECT number = 0 FROM numbers(1)), toNullable(1), 1)), toTypeName(1 OR staticIf((SELECT number = 1 FROM numbers(1)), toNullable(1), 1));

SELECT '-- If the query is analyzed without execution, a scalar subquery is not executed, and `staticIf` cannot be used along with it';
CREATE VIEW static_if_view AS SELECT staticIf((SELECT number = 0 FROM numbers(1)), 42, 'text') AS x; -- { serverError BAD_ARGUMENTS }
CREATE VIEW static_if_view AS SELECT staticIf((SELECT number = 0 FROM numbers(1)), 42, nonexistent) AS x; -- { serverError BAD_ARGUMENTS }
CREATE TABLE static_if_from_query ENGINE = Memory AS SELECT staticIf((SELECT 1), 42, 'text') AS x; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW static_if_view ENGINE = MergeTree ORDER BY x AS SELECT staticIf((SELECT 1), 42, 'text') AS x FROM static_if; -- { serverError BAD_ARGUMENTS }
SELECT * FROM view(SELECT staticIf((SELECT 1), 42, 'text') AS x); -- { serverError BAD_ARGUMENTS }
CREATE VIEW static_if_view AS SELECT staticIf(EXISTS (SELECT 1), 42, 'text') AS x SETTINGS execute_exists_as_scalar_subquery = 1; -- { serverError BAD_ARGUMENTS }
CREATE VIEW static_if_view AS SELECT staticIf(toColumnTypeName(EXISTS (SELECT 1)) = 'Const(UInt8)', 42, 'text') AS x SETTINGS execute_exists_as_scalar_subquery = 1; -- { serverError BAD_ARGUMENTS }

SELECT '-- All the indirect ways as well: there is a subquery that is not executed';
CREATE VIEW static_if_view AS SELECT staticIf(multiIf((SELECT number = 0 FROM numbers(1)), 1, 1, 0, nonexistent), 42, 'text') AS x; -- { serverError BAD_ARGUMENTS }
CREATE VIEW static_if_view AS WITH multiIf((SELECT number = 0 FROM numbers(1)), 1, 1, 0, nonexistent) AS c SELECT c, staticIf(c, 42, 'text') AS x; -- { serverError BAD_ARGUMENTS }
CREATE VIEW static_if_view AS WITH (x -> staticIf(x = 1, 42, 'text')) AS f SELECT f(multiIf((SELECT number = 0 FROM numbers(1)), 1, 1, 0, nonexistent)) AS result; -- { serverError BAD_ARGUMENTS }
CREATE VIEW static_if_view AS SELECT staticIf(toTypeName(x) = 'UInt64', 42, 'text') AS r FROM (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent) AS x FROM numbers(1)); -- { serverError BAD_ARGUMENTS }
CREATE VIEW static_if_view AS SELECT staticIf(toTypeName(`x.1`) = 'UInt8', 42, 'text') AS r FROM (SELECT untuple(multiIf((SELECT number = 0 FROM numbers(1)), tuple(1), 1, tuple('text'), nonexistent)) AS x); -- { serverError BAD_ARGUMENTS }
CREATE VIEW static_if_view AS SELECT staticIf(toTypeName(tuple(a.*)) = 'Tuple(UInt64)', 42, 'text') AS r FROM (SELECT 0::UInt8 AS x) AS a JOIN (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 2, nonexistent) AS x FROM numbers(1)) AS b USING (x); -- { serverError BAD_ARGUMENTS }
CREATE VIEW static_if_view AS SELECT arrayMap(x -> staticIf(toTypeName(x) = 'UInt64', 42, 'text'), [multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent)]) AS r FROM numbers(1); -- { serverError BAD_ARGUMENTS }
CREATE TABLE static_if_from_query ENGINE = Memory AS WITH t AS MATERIALIZED (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent) AS x FROM numbers(1)) SELECT staticIf(toTypeName(x) = 'UInt64', 42, 'text') AS r FROM t SETTINGS enable_materialized_cte = 1; -- { serverError BAD_ARGUMENTS }

SELECT '-- It is not tracked what the condition is calculated from: a subquery elsewhere in the query is the same, in any order';
CREATE VIEW static_if_view AS SELECT staticIf(1, 42, 'text') AS x, (SELECT 1) AS y; -- { serverError BAD_ARGUMENTS }
CREATE VIEW static_if_view AS SELECT (SELECT 1) AS y, staticIf(1, 42, 'text') AS x; -- { serverError BAD_ARGUMENTS }
CREATE VIEW static_if_view AS SELECT staticIf(toTypeName(k) = 'UInt32', 42, 'text') AS x FROM static_if WHERE k = (SELECT 3); -- { serverError BAD_ARGUMENTS }
CREATE VIEW static_if_view AS SELECT x FROM (SELECT staticIf(toTypeName(k) = 'UInt32', 42, 'text') AS x FROM static_if) WHERE x = (SELECT 42); -- { serverError BAD_ARGUMENTS }
CREATE VIEW static_if_view AS SELECT (SELECT staticIf(1, 42, 'text')) AS x; -- { serverError BAD_ARGUMENTS }

SELECT '-- A subquery in the expression that is not chosen is not analyzed; a subquery of IN and an argument of a table function do not have placeholders';
CREATE VIEW static_if_view AS SELECT staticIf(toTypeName(k) = 'UInt32', 42, (SELECT 'text')) AS x FROM static_if WHERE k IN (SELECT 3);
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 'static_if_view' ORDER BY position;
SELECT x, toTypeName(x) FROM static_if_view;
DROP VIEW static_if_view;
CREATE VIEW static_if_view AS SELECT staticIf(toTypeName(number) = 'UInt64', 42, 'text') AS x FROM numbers(assumeNotNull((SELECT 1)));
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 'static_if_view' ORDER BY position;
SELECT x, toTypeName(x) FROM static_if_view;
DROP VIEW static_if_view;

SELECT '-- A query that is executed has both';
WITH (SELECT 1) AS c SELECT c, staticIf(toTypeName(k) = 'UInt32', 42, 'text') AS x, toTypeName(x) FROM static_if WHERE k = (SELECT 3);
SELECT staticIf(toTypeName(k) = 'UInt32', (SELECT 42), 'text') AS x, staticIf(toTypeName(s) = 'UInt32', 42, 'text') AS y, toTypeName(y) FROM static_if LIMIT 1;

SELECT '-- A subquery in the chosen expression, and a condition on the type of a column of a subquery';
SELECT staticIf(1, (SELECT 42), 'text') AS x, toTypeName(x);
SELECT staticIf(toTypeName(x) = 'UInt8', x + 1, concat(x, '!')) AS y, toTypeName(y) FROM (SELECT 1 AS x);

SELECT '-- The structure of a view and of a table created from a query is of the chosen expression';
CREATE VIEW static_if_view AS SELECT staticIf(toTypeName(s) = 'String', 42, 'text') AS x, staticIf(toTypeName(k) = 'String', 42, 'text') AS y FROM static_if;
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 'static_if_view' ORDER BY position;
SELECT x, toTypeName(x), y, toTypeName(y) FROM static_if_view LIMIT 1;
DROP VIEW static_if_view;
CREATE TABLE static_if_from_query ENGINE = Memory AS SELECT staticIf(toTypeName(s) = 'String', 42, 'text') AS x, staticIf(toTypeName(k) = 'UInt32', 42, nonexistent) AS y FROM static_if LIMIT 1;
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 'static_if_from_query' ORDER BY position;
SELECT * FROM static_if_from_query;
DROP TABLE static_if_from_query;

DROP TABLE static_if;
