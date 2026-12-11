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
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN SELECT staticIf(toTypeName(k) = 'UInt32', sum(k), sum(toFloat64OrNull(toString(k)))) FROM static_if) WHERE explain LIKE '%Aggregates:%';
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

SELECT '-- The condition must not depend on a subquery, which is not executed when the query is only analyzed';
SELECT staticIf((SELECT number = 0 FROM numbers(1)), 42, 'text'); -- { serverError BAD_ARGUMENTS }
SELECT staticIf((SELECT 1) = 1 AND 1, 42, 'text'); -- { serverError BAD_ARGUMENTS }
SELECT staticIf(EXISTS (SELECT 1), 42, 'text'); -- { serverError BAD_ARGUMENTS }
SELECT staticIf(1 IN (SELECT 1), 42, 'text'); -- { serverError BAD_ARGUMENTS }
SELECT staticIf(empty((SELECT [1, 2])), 42, 'text'); -- { serverError BAD_ARGUMENTS }
WITH (SELECT 1) AS c SELECT staticIf(c, 42, 'text'); -- { serverError BAD_ARGUMENTS }
WITH (SELECT 1) AS c SELECT c, staticIf(c + 1 > 0, 42, 'text'); -- { serverError BAD_ARGUMENTS }
SELECT staticIf(0, 1, staticIf((SELECT 1), 42, 'text')); -- { serverError BAD_ARGUMENTS }
CREATE VIEW static_if_view AS SELECT staticIf((SELECT number = 0 FROM numbers(1)), 42, 'text') AS x; -- { serverError BAD_ARGUMENTS }
CREATE VIEW static_if_view AS SELECT staticIf((SELECT number = 0 FROM numbers(1)), 42, nonexistent) AS x; -- { serverError BAD_ARGUMENTS }
CREATE TABLE static_if_from_query ENGINE = Memory AS SELECT staticIf((SELECT 1), 42, 'text') AS x; -- { serverError BAD_ARGUMENTS }

SELECT '-- Also if no trace of the subquery is left: `if` and `multiIf` with an invalid argument are replaced by the chosen argument';
SELECT staticIf(multiIf((SELECT number = 0 FROM numbers(1)), 1, 1, 0, nonexistent), 42, 'text'); -- { serverError BAD_ARGUMENTS }
SELECT staticIf(if((SELECT number = 0 FROM numbers(1)), 1, nonexistent), 42, 'text'); -- { serverError BAD_ARGUMENTS }
SELECT staticIf(multiIf((SELECT number = 0 FROM numbers(1)), 1, 1, 0, nonexistent) + 1 > 1, 42, 'text'); -- { serverError BAD_ARGUMENTS }
SELECT staticIf(toTypeName(multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent)) = 'String', 42, 'text') FROM numbers(1); -- { serverError BAD_ARGUMENTS }
SELECT arrayMap(x -> staticIf(multiIf((SELECT number = 0 FROM numbers(1)), 1, 1, 0, nonexistent), x, 'text'), [1, 2]); -- { serverError BAD_ARGUMENTS }
CREATE VIEW static_if_view AS SELECT staticIf(multiIf((SELECT number = 0 FROM numbers(1)), 1, 1, 0, nonexistent), 42, 'text') AS x; -- { serverError BAD_ARGUMENTS }

SELECT '-- And through aliases: an alias that is resolved for the condition, one that was resolved before, and one of an expression that was resolved in its place';
SELECT staticIf(c, 42, 'text'), multiIf((SELECT number = 0 FROM numbers(1)), 1, 1, 0, nonexistent) AS c; -- { serverError BAD_ARGUMENTS }
WITH multiIf((SELECT number = 0 FROM numbers(1)), 1, 1, 0, nonexistent) AS c SELECT staticIf(c, 42, 'text'); -- { serverError BAD_ARGUMENTS }
WITH multiIf((SELECT number = 0 FROM numbers(1)), 1, 1, 0, nonexistent) AS c SELECT c, staticIf(c, 42, 'text'); -- { serverError BAD_ARGUMENTS }
WITH multiIf((SELECT number = 0 FROM numbers(1)), 1, 1, 0, nonexistent) AS c SELECT c, c, staticIf(c, 42, 'text'); -- { serverError BAD_ARGUMENTS }
WITH if((SELECT number = 0 FROM numbers(1)), 1, nonexistent) AS c SELECT c, staticIf(c, 42, 'text'); -- { serverError BAD_ARGUMENTS }
WITH multiIf((SELECT number = 0 FROM numbers(1)), 1, 1, 0, nonexistent) AS c, c + 0 AS d SELECT c, d, staticIf(d = 1, 42, 'text'); -- { serverError BAD_ARGUMENTS }
WITH multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent) AS c SELECT c, staticIf(toTypeName(c) = 'String', 42, 'text') FROM numbers(1); -- { serverError BAD_ARGUMENTS }
WITH multiIf((SELECT number = 0 FROM numbers(1)), 1, 1, 0, nonexistent) AS c SELECT c FROM numbers(1) WHERE staticIf(c, number = 0, number = 1); -- { serverError BAD_ARGUMENTS }
WITH multiIf((SELECT number = 0 FROM numbers(1)), 1, 1, 0, nonexistent) AS c SELECT c, (SELECT staticIf(c, 42, 'text')); -- { serverError BAD_ARGUMENTS }
WITH multiIf((SELECT number = 0 FROM numbers(1)), 1, 1, 0, nonexistent) AS c SELECT c, arrayMap(x -> staticIf(c, x, 'text'), [1, 2]); -- { serverError BAD_ARGUMENTS }
SELECT arrayMap(x -> multiIf((SELECT number = 0 FROM numbers(1)), 1, 1, 0, nonexistent), [1])[1] AS c, staticIf(c = 1, 42, 'text'); -- { serverError BAD_ARGUMENTS }
SELECT arrayMap(x -> multiIf((SELECT number = 0 FROM numbers(1)), 1, 1, 0, nonexistent), [1])[1] AS c, c + 1 AS d, d AS e, staticIf(e = 2, 42, 'text'); -- { serverError BAD_ARGUMENTS }
CREATE VIEW static_if_view AS WITH multiIf((SELECT number = 0 FROM numbers(1)), 1, 1, 0, nonexistent) AS c SELECT c, staticIf(c, 42, 'text') AS x; -- { serverError BAD_ARGUMENTS }
CREATE TABLE static_if_from_query ENGINE = Memory AS WITH multiIf((SELECT number = 0 FROM numbers(1)), 1, 1, 0, nonexistent) AS c SELECT c, staticIf(c, 42, 'text') AS x; -- { serverError BAD_ARGUMENTS }

SELECT '-- And through an argument of a lambda: an expression that was resolved before the lambda is called, and the type of an argument of a higher-order function';
WITH (x -> staticIf(x = 1, 42, 'text')) AS f SELECT f(multiIf((SELECT number = 0 FROM numbers(1)), 1, 1, 0, nonexistent)); -- { serverError BAD_ARGUMENTS }
WITH (x -> staticIf(toTypeName(x) = 'UInt64', 42, 'text')) AS f SELECT f(multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent)) FROM numbers(1); -- { serverError BAD_ARGUMENTS }
WITH (x -> staticIf(toTypeName(x) = 'UInt64', 42, 'text')) AS f SELECT f(if((SELECT number = 0 FROM numbers(1)), number, nonexistent)) FROM numbers(1); -- { serverError BAD_ARGUMENTS }
WITH (x -> staticIf(x = 1, 42, 'text')) AS f SELECT f((SELECT 1)); -- { serverError BAD_ARGUMENTS }
WITH (x -> staticIf(x = 1, 42, 'text')) AS f, (y -> f(y + 0)) AS g SELECT g(multiIf((SELECT number = 0 FROM numbers(1)), 1, 1, 0, nonexistent)); -- { serverError BAD_ARGUMENTS }
WITH (x -> staticIf(x.1 = 1, 42, 'text')) AS f SELECT f(multiIf((SELECT number = 0 FROM numbers(1)), (1, 2), 1, (0, 2), nonexistent)); -- { serverError BAD_ARGUMENTS }
WITH (x -> staticIf(x = 1, 42, 'text')) AS f, multiIf((SELECT number = 0 FROM numbers(1)), 1, 1, 0, nonexistent) AS c SELECT c, f(c); -- { serverError BAD_ARGUMENTS }
WITH (x -> x = 1) AS p, (x -> staticIf(p(x), 42, 'text')) AS f SELECT f(multiIf((SELECT number = 0 FROM numbers(1)), 1, 1, 0, nonexistent)); -- { serverError BAD_ARGUMENTS }
SELECT arrayMap(x -> staticIf(toTypeName(x) = 'UInt64', 42, 'text'), [multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent)]) FROM numbers(1); -- { serverError BAD_ARGUMENTS }
SELECT arrayMap(x -> staticIf(toTypeName(x) = 'UInt8', x + 1, 'text'), (SELECT [1, 2])); -- { serverError BAD_ARGUMENTS }
SELECT arrayMap((x, y) -> staticIf(toTypeName(y) = 'UInt64', x, 'text'), [1], [multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent)]) FROM numbers(1); -- { serverError BAD_ARGUMENTS }
SELECT arrayMap(x -> staticIf(toTypeName(x.1) = 'UInt64', 42, 'text'), [(multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent), 1)]) FROM numbers(1); -- { serverError BAD_ARGUMENTS }
SELECT arrayMap(x -> arrayMap(y -> staticIf(toTypeName(x) = 'UInt64', y, 'text'), [1]), [multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent)]) FROM numbers(1); -- { serverError BAD_ARGUMENTS }
CREATE VIEW static_if_view AS WITH (x -> staticIf(x = 1, 42, 'text')) AS f SELECT f(multiIf((SELECT number = 0 FROM numbers(1)), 1, 1, 0, nonexistent)) AS result; -- { serverError BAD_ARGUMENTS }
CREATE VIEW static_if_view AS WITH (x -> staticIf(toTypeName(x) = 'UInt64', 42, 'text')) AS f SELECT f(multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent)) AS result FROM numbers(1); -- { serverError BAD_ARGUMENTS }

SELECT '-- And through a column that stands for such an expression, so its type depends on the subquery: a column of a subquery, of a union, of a materialized CTE, of ARRAY JOIN, of JOIN USING, of a recursive CTE, also taken by a matcher and changed by a column transformer';
SELECT staticIf(toTypeName(x) = 'UInt64', 42, 'text') FROM (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent) AS x FROM numbers(1)); -- { serverError BAD_ARGUMENTS }
SELECT staticIf(toTypeName(a.x) = 'UInt64', 42, 'text') FROM (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent) AS x FROM numbers(1)) AS a; -- { serverError BAD_ARGUMENTS }
SELECT staticIf(toTypeName(x) = 'UInt64', 42, 'text') FROM (SELECT * FROM (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent) AS x FROM numbers(1))); -- { serverError BAD_ARGUMENTS }
SELECT staticIf(toTypeName(y) = 'UInt64', 42, 'text') FROM (SELECT x AS y FROM (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent) AS x FROM numbers(1))); -- { serverError BAD_ARGUMENTS }
SELECT staticIf(toTypeName(`plus(x, 1)`) = 'UInt64', 42, 'text') FROM (SELECT * APPLY (v -> v + 1) FROM (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 2, nonexistent) AS x FROM numbers(1))); -- { serverError BAD_ARGUMENTS }
SELECT staticIf(toTypeName(x) = 'UInt64', 42, 'text') FROM (SELECT x FROM (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent) AS x FROM numbers(1)) GROUP BY x); -- { serverError BAD_ARGUMENTS }
SELECT staticIf(toTypeName(x) = 'UInt64', 42, 'text') FROM (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent) AS x FROM numbers(1) UNION ALL SELECT 1::UInt64); -- { serverError BAD_ARGUMENTS }
SELECT staticIf(toTypeName(x) = 'UInt64', 42, 'text') FROM (SELECT 1::UInt64 AS x UNION ALL SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 2, nonexistent) FROM numbers(1)); -- { serverError BAD_ARGUMENTS }
WITH t AS (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent) AS x FROM numbers(1)) SELECT staticIf(toTypeName(x) = 'UInt64', 42, 'text') FROM t; -- { serverError BAD_ARGUMENTS }
SELECT staticIf(toTypeName(x) = 'UInt64', 42, 'text') FROM numbers(1) ARRAY JOIN [multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent)] AS x; -- { serverError BAD_ARGUMENTS }
SELECT staticIf(toTypeName(x) = 'UInt64', 42, 'text') FROM (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 2, nonexistent) AS x FROM numbers(1)) AS a JOIN (SELECT 0::UInt8 AS x) AS b USING (x); -- { serverError BAD_ARGUMENTS }
SELECT staticIf(toTypeName(x) = 'UInt64', 42, 'text') FROM (SELECT 0::UInt8 AS x) AS a JOIN (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 2, nonexistent) AS x FROM numbers(1)) AS b USING (x); -- { serverError BAD_ARGUMENTS }
SELECT staticIf(toTypeName(tuple(*)) = 'Tuple(UInt64)', 42, 'text') FROM (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent) AS x FROM numbers(1)); -- { serverError BAD_ARGUMENTS }
SELECT staticIf(toTypeName(x.1) = 'UInt64', 42, 'text') FROM (SELECT multiIf((SELECT number = 0 FROM numbers(1)), (number, 1), 1, ('text', 1), nonexistent) AS x FROM numbers(1)); -- { serverError BAD_ARGUMENTS }
SELECT arrayMap(y -> staticIf(toTypeName(x) = 'UInt64', y, 'text'), [1]) FROM (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent) AS x FROM numbers(1)); -- { serverError BAD_ARGUMENTS }
SELECT staticIf(toTypeName(x) = 'UInt8', x + 1, concat(x, '!')) FROM (SELECT (SELECT 'a') AS x); -- { serverError BAD_ARGUMENTS }
SELECT n, x FROM (SELECT number AS n, multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent) AS x FROM numbers(3)) ORDER BY n WITH FILL TO 5 INTERPOLATE (x AS staticIf(toTypeName(x) = 'UInt64', x + 1, x)); -- { serverError BAD_ARGUMENTS }
WITH RECURSIVE t AS (SELECT multiIf((SELECT number = 0 FROM numbers(1)), toUInt64(1), 1, 'text', nonexistent) AS x UNION ALL SELECT staticIf(toTypeName(x) = 'UInt64', x + 1, x) FROM t WHERE x < 3) SELECT * FROM t; -- { serverError BAD_ARGUMENTS }
CREATE VIEW static_if_view AS SELECT staticIf(toTypeName(x) = 'UInt64', 42, 'text') AS r FROM (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent) AS x FROM numbers(1)); -- { serverError BAD_ARGUMENTS }
SELECT staticIf(toTypeName(tuple(a.*)) = 'Tuple(UInt64)', 42, 'text') FROM (SELECT 0::UInt8 AS x) AS a JOIN (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 2, nonexistent) AS x FROM numbers(1)) AS b USING (x); -- { serverError BAD_ARGUMENTS }
SELECT staticIf(toTypeName(tuple(b.*)) = 'Tuple(UInt64)', 42, 'text') FROM (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 2, nonexistent) AS x FROM numbers(1)) AS a JOIN (SELECT 0::UInt8 AS x) AS b USING (x); -- { serverError BAD_ARGUMENTS }
SELECT staticIf(toTypeName(tuple(*)) = 'Tuple(UInt64)', 42, 'text') FROM (SELECT 0::UInt8 AS x) AS a JOIN (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 2, nonexistent) AS x FROM numbers(1)) AS b USING (x); -- { serverError BAD_ARGUMENTS }
SELECT staticIf(toTypeName(tuple(*)) = 'Tuple(UInt64)', 42, 'text') FROM (SELECT 0::UInt8 AS x) AS a FULL JOIN (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 2, nonexistent) AS x FROM numbers(1)) AS b USING (x); -- { serverError BAD_ARGUMENTS }
SELECT staticIf(toTypeName(tuple(a.COLUMNS('x'))) = 'Tuple(UInt64)', 42, 'text') FROM (SELECT 0::UInt8 AS x) AS a JOIN (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 2, nonexistent) AS x FROM numbers(1)) AS b USING (x); -- { serverError BAD_ARGUMENTS }
SELECT staticIf(toTypeName(tuple(a.*)) = 'Tuple(UInt64)', 42, 'text') FROM (SELECT 0::UInt64 AS x) AS a JOIN (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 2, nonexistent) AS x FROM numbers(1)) AS b USING (x); -- { serverError BAD_ARGUMENTS }
SELECT staticIf(toTypeName(tuple(a.*)) = 'Tuple(UInt64)', 42, 'text') FROM (SELECT 0::UInt8 AS x) AS a JOIN (SELECT 0::UInt8 AS x) AS c USING (x) JOIN (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 2, nonexistent) AS x FROM numbers(1)) AS b USING (x); -- { serverError BAD_ARGUMENTS }
SELECT staticIf(toTypeName(tuple(a.*)) = 'Tuple(UInt64)', 42, 'text') FROM (SELECT 0::UInt8 AS x) AS a LEFT JOIN (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 2, nonexistent) AS x FROM numbers(1)) AS b USING (x) SETTINGS join_use_nulls = 1; -- { serverError BAD_ARGUMENTS }
SELECT staticIf(toTypeName(tuple(a.*)) = 'Tuple(Nullable(UInt64))', 42, 'text') FROM (SELECT 0::UInt8 AS x) AS a JOIN (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 2, nonexistent) AS x FROM numbers(1)) AS b USING (x) GROUP BY x WITH ROLLUP SETTINGS group_by_use_nulls = 1; -- { serverError BAD_ARGUMENTS }
SELECT staticIf(toTypeName(x) = 'UInt64', 42, 'text') FROM (SELECT a.* FROM (SELECT 0::UInt8 AS x) AS a JOIN (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 2, nonexistent) AS x FROM numbers(1)) AS b USING (x)); -- { serverError BAD_ARGUMENTS }
SELECT staticIf(toTypeName(x) = 'UInt64', 42, 'text') FROM (SELECT * FROM (SELECT 0::UInt8 AS x) AS a JOIN (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 2, nonexistent) AS x FROM numbers(1)) AS b USING (x)); -- { serverError BAD_ARGUMENTS }
SELECT a.* APPLY (y -> staticIf(toTypeName(y) = 'UInt64', 42, 'text')) FROM (SELECT 0::UInt8 AS x) AS a JOIN (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 2, nonexistent) AS x FROM numbers(1)) AS b USING (x); -- { serverError BAD_ARGUMENTS }
SELECT staticIf(toTypeName(tuple(a.* APPLY toNullable)) = 'Tuple(Nullable(UInt64))', 42, 'text') FROM (SELECT 0::UInt8 AS x) AS a JOIN (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 2, nonexistent) AS x FROM numbers(1)) AS b USING (x); -- { serverError BAD_ARGUMENTS }
WITH t AS MATERIALIZED (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent) AS x FROM numbers(1)) SELECT staticIf(toTypeName(x) = 'UInt64', 42, 'text') FROM t SETTINGS enable_materialized_cte = 1; -- { serverError BAD_ARGUMENTS }
WITH t AS MATERIALIZED (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent) AS x FROM numbers(1)) SELECT staticIf(toTypeName(tuple(*)) = 'Tuple(UInt64)', 42, 'text') FROM t SETTINGS enable_materialized_cte = 1; -- { serverError BAD_ARGUMENTS }
WITH t AS MATERIALIZED (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent) AS x FROM numbers(1)) SELECT staticIf(toTypeName(t2.x) = 'UInt64', 42, 'text') FROM t AS t1, t AS t2 SETTINGS enable_materialized_cte = 1; -- { serverError BAD_ARGUMENTS }
WITH t AS MATERIALIZED (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent) AS x FROM numbers(1)) SELECT staticIf(toTypeName(y) = 'UInt64', 42, 'text') FROM (SELECT x AS y FROM t) SETTINGS enable_materialized_cte = 1; -- { serverError BAD_ARGUMENTS }
WITH t AS MATERIALIZED (SELECT 1::UInt64 AS x UNION ALL SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 2, nonexistent) FROM numbers(1)) SELECT staticIf(toTypeName(x) = 'UInt64', 42, 'text') FROM t SETTINGS enable_materialized_cte = 1; -- { serverError BAD_ARGUMENTS }
SELECT * APPLY defaultValueOfArgumentType APPLY (y -> staticIf(toTypeName(y) = 'UInt64', 42, 'text')) FROM (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent) AS x FROM numbers(1)); -- { serverError BAD_ARGUMENTS }
SELECT staticIf(toTypeName(d_x) = 'UInt64', 42, 'text') FROM (SELECT * APPLY (defaultValueOfArgumentType, 'd_') FROM (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent) AS x FROM numbers(1))); -- { serverError BAD_ARGUMENTS }
SELECT staticIf(toTypeName(tuple(* APPLY identity)) = 'Tuple(UInt64)', 42, 'text') FROM (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent) AS x FROM numbers(1)); -- { serverError BAD_ARGUMENTS }
SELECT staticIf(toTypeName(tuple(* REPLACE ((SELECT 1) AS y))) = 'Tuple(UInt8)', 42, 'text') FROM (SELECT 1 AS y); -- { serverError BAD_ARGUMENTS }
SELECT staticIf(toTypeName(tuple(* EXCEPT y)) = 'Tuple(UInt8)', 42, 'text') FROM (SELECT (SELECT 1) AS x, 1 AS y); -- { serverError BAD_ARGUMENTS }
SELECT staticIf(toTypeName(tuple(t.*)) = 'Tuple(UInt64)', 42, 'text') FROM (SELECT tuple(multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent)) AS t FROM numbers(1)); -- { serverError BAD_ARGUMENTS }
SELECT staticIf(toTypeName(tuple(*)) = 'Tuple(UInt64)', 42, 'text') FROM (SELECT [multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent)] AS x FROM numbers(1)) ARRAY JOIN x; -- { serverError BAD_ARGUMENTS }
CREATE VIEW static_if_view AS SELECT staticIf(toTypeName(tuple(a.*)) = 'Tuple(UInt64)', 42, 'text') AS r FROM (SELECT 0::UInt8 AS x) AS a JOIN (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 2, nonexistent) AS x FROM numbers(1)) AS b USING (x); -- { serverError BAD_ARGUMENTS }
CREATE TABLE static_if_from_query ENGINE = Memory AS WITH t AS MATERIALIZED (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent) AS x FROM numbers(1)) SELECT staticIf(toTypeName(x) = 'UInt64', 42, 'text') AS r FROM t SETTINGS enable_materialized_cte = 1; -- { serverError BAD_ARGUMENTS }

SELECT '-- A subquery that takes no part in the condition does not matter';
WITH (SELECT 1) AS c SELECT c, staticIf(toTypeName(k) = 'UInt32', 42, 'text') AS x, toTypeName(x) FROM static_if WHERE k = (SELECT 3);
SELECT x, toTypeName(x) FROM (WITH multiIf((SELECT number = 0 FROM numbers(1)), 1, 1, 0, nonexistent) AS c SELECT c, staticIf(toTypeName(k) = 'UInt32', c + 41, 'text') AS x FROM static_if LIMIT 1);
SELECT staticIf(toTypeName(k) = 'UInt32', (SELECT 42), 'text') AS x, staticIf(toTypeName(s) = 'UInt32', 42, 'text') AS y, toTypeName(y) FROM static_if LIMIT 1;
SELECT arrayMap(x -> staticIf(toTypeName(k) = 'UInt32', x + 1, 'text'), (SELECT [1, 2])) FROM static_if LIMIT 1;
WITH (x -> staticIf(x = 1, 42, 'text')) AS f SELECT f(1), f(2), (SELECT 1);
WITH ((x, y) -> staticIf(y = 1, x, 'text')) AS f SELECT f(multiIf((SELECT number = 0 FROM numbers(1)), 1, 1, 0, nonexistent), 1);
SELECT staticIf(toTypeName(y) = 'UInt8', 42, 'text') AS r, toTypeName(r) FROM (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent) AS x, 1 AS y FROM numbers(1));
SELECT staticIf(toTypeName(y) = 'UInt8', 42, 'text') AS r, toTypeName(r) FROM (SELECT * FROM (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent) AS x, 1 AS y FROM numbers(1)));
SELECT staticIf(toTypeName(y) = 'UInt8', 42, 'text') AS r, toTypeName(r) FROM (SELECT 1 AS y FROM numbers(1) WHERE number = (SELECT 0));
SELECT staticIf(toTypeName(n) = 'UInt64', 42, 'text') AS r, toTypeName(r) FROM (SELECT number AS n, multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent) AS x FROM numbers(1));
SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent) AS x, staticIf(toTypeName(number) = 'UInt64', 42, 'text') AS r, toTypeName(r) FROM numbers(1);
SELECT n, x FROM (SELECT number AS n, multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent) AS x FROM numbers(2)) ORDER BY n WITH FILL TO 4 INTERPOLATE (x AS staticIf(toTypeName(n) = 'UInt64', x + 1, x));
SELECT staticIf(toTypeName(b) = 'UInt8', 42, 'text') AS r, toTypeName(r) FROM numbers(1) ARRAY JOIN [(SELECT 1)] AS a, [2] AS b;
SELECT staticIf(toTypeName(y) = 'UInt8', 42, 'text') AS r, toTypeName(r) FROM (SELECT 1 AS y) AS a JOIN (SELECT (SELECT 1) AS z, 1 AS y) AS b USING (y);
SELECT staticIf(toTypeName(number) = 'UInt64', 42, 'text') AS r, toTypeName(r) FROM numbers(assumeNotNull((SELECT 1)));
WITH RECURSIVE t AS (SELECT toUInt64(1) AS x UNION ALL SELECT staticIf(toTypeName(x) = 'UInt64', x + 1, x) FROM t WHERE x < 3) SELECT x, (SELECT 1) FROM t ORDER BY x;
SELECT staticIf(toTypeName(tuple(* EXCEPT x)) = 'Tuple(UInt8)', 42, 'text') AS r, toTypeName(r) FROM (SELECT (SELECT 1) AS x, 1 AS y);
SELECT staticIf(toTypeName(tuple(* REPLACE 1 AS x)) = 'Tuple(UInt8)', 42, 'text') AS r, toTypeName(r) FROM (SELECT (SELECT 1) AS x);
SELECT staticIf(toTypeName(tuple(* APPLY (c -> 1))) = 'Tuple(UInt8)', 42, 'text') AS r, toTypeName(r) FROM (SELECT (SELECT 1) AS x);
SELECT staticIf(toTypeName(tuple(COLUMNS('^y$'))) = 'Tuple(UInt8)', 42, 'text') AS r, toTypeName(r) FROM (SELECT (SELECT 1) AS x, 1 AS y);
SELECT staticIf(toTypeName(tuple(c.*)) = 'Tuple(UInt8)', 42, 'text') AS r, toTypeName(r) FROM (SELECT 0::UInt8 AS x) AS a JOIN (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 2, nonexistent) AS x FROM numbers(1)) AS b USING (x) CROSS JOIN (SELECT 1::UInt8 AS x) AS c;
SELECT staticIf(toTypeName(c.x) = 'UInt8', 42, 'text') AS r, toTypeName(r) FROM (SELECT 0::UInt8 AS x) AS a JOIN (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 2, nonexistent) AS x FROM numbers(1)) AS b USING (x) CROSS JOIN (SELECT 1::UInt8 AS x) AS c;
SELECT staticIf(toTypeName(tuple(a.*)) = 'Tuple(UInt8)', 42, 'text') AS r, toTypeName(r) FROM (SELECT 0::UInt8 AS k) AS a JOIN (SELECT 0::UInt8 AS k, multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 2, nonexistent) AS x FROM numbers(1)) AS b USING (k);
SELECT staticIf(toTypeName(tuple(a.* EXCEPT x)) = 'Tuple(UInt8)', 42, 'text') AS r, toTypeName(r) FROM (SELECT 0::UInt8 AS x, 1::UInt8 AS y) AS a JOIN (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 2, nonexistent) AS x FROM numbers(1)) AS b USING (x);
SELECT staticIf(toTypeName(tuple(* EXCEPT x)) = 'Tuple(UInt8)', 42, 'text') AS r, toTypeName(r) FROM (SELECT 0::UInt8 AS x, 1::UInt8 AS y) AS a JOIN (SELECT multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 2, nonexistent) AS x FROM numbers(1)) AS b USING (x);
SELECT staticIf(toTypeName(tuple(a.*)) = 'Tuple(UInt64)', 42, 'text') AS r, toTypeName(r) FROM (SELECT 0::UInt8 AS x) AS a JOIN (SELECT 0::UInt64 AS x) AS b USING (x);
WITH t AS MATERIALIZED (SELECT 1 AS y, multiIf((SELECT number = 0 FROM numbers(1)), number, 1, 'text', nonexistent) AS x FROM numbers(1)) SELECT staticIf(toTypeName(y) = 'UInt8', 42, 'text') AS r, toTypeName(r) FROM t SETTINGS enable_materialized_cte = 1;
WITH t AS MATERIALIZED (SELECT number AS x FROM numbers(1) WHERE number = (SELECT 0)) SELECT staticIf(toTypeName(x) = 'UInt64', 42, 'text') AS r, toTypeName(r) FROM t SETTINGS enable_materialized_cte = 1;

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
