-- `true` and `1` compare equal in the analyzer, but they are different values of a subquery column.

SELECT 'constants';
SELECT * FROM (SELECT true AS x, 1 AS x);
SELECT * FROM (SELECT 1 AS x, true AS x);

SELECT 'inside a function';
SELECT * FROM (SELECT toString(materialize(true)) AS x, toString(materialize(1)) AS x);

SELECT 'by name';
SELECT x, toTypeName(x) FROM (SELECT true AS x, 1 AS x);

SELECT 'inside an array';
SELECT * FROM (SELECT [true] AS x, [1] AS x);

SELECT 'CTE';
WITH c AS (SELECT true AS x, 1 AS x) SELECT * FROM c;

SELECT 'reused alias';
SELECT * FROM (SELECT isNotNull(true AS x), 1 AS x, x);

SELECT 'different values';
SELECT * FROM (SELECT true AS x, 2 AS x); -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }
