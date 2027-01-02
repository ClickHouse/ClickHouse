-- Two expressions that share an alias are compared by the analyzer, and a query in which the same
-- alias names two different expressions is rejected with MULTIPLE_EXPRESSIONS_FOR_ALIAS. See the
-- 26.10 changelog entry for https://github.com/ClickHouse/ClickHouse/pull/120234 ("two lambdas
-- sharing an alias ... Such a query now reports MULTIPLE_EXPRESSIONS_FOR_ALIAS") and the
-- "Expression Aliases" section of docs/reference/syntax.mdx (aliases are global for a query).
-- When the shared alias holds a subquery with a JOIN, that comparison reaches
-- JoinNode::isEqualImpl, which compares the two joins by locality, strictness, kind,
-- USING, NATURAL and LATERAL. Each pair below differs in exactly one of these.

SELECT 'equal joins';
-- Two identical joins compare equal, so one alias names one expression and the query is accepted.
SELECT number,
       number IN (SELECT l.number FROM numbers(2) AS l LEFT JOIN numbers(2) AS r ON l.number = r.number) AS a,
       number IN (SELECT l.number FROM numbers(2) AS l LEFT JOIN numbers(2) AS r ON l.number = r.number) AS a
FROM numbers(3)
ORDER BY number;

SELECT 'different locality';
SELECT number IN (SELECT l.number FROM numbers(2) AS l GLOBAL LEFT JOIN numbers(2) AS r ON 0) AS a,
       number IN (SELECT l.number FROM numbers(2) AS l LEFT JOIN numbers(2) AS r ON 0) AS a
FROM numbers(3); -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }

SELECT 'different strictness';
SELECT number IN (SELECT l.number FROM numbers(2) AS l ANY LEFT JOIN numbers(2) AS r ON 0) AS a,
       number IN (SELECT l.number FROM numbers(2) AS l ALL LEFT JOIN numbers(2) AS r ON 0) AS a
FROM numbers(3); -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }

SELECT 'different kind';
SELECT number IN (SELECT l.number FROM numbers(2) AS l LEFT JOIN numbers(2) AS r ON 0) AS a,
       number IN (SELECT l.number FROM numbers(2) AS l INNER JOIN numbers(2) AS r ON 0) AS a
FROM numbers(3); -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }

SELECT 'USING against ON';
SELECT number IN (SELECT l.number FROM numbers(2) AS l LEFT JOIN numbers(2) AS r USING (number)) AS a,
       number IN (SELECT l.number FROM numbers(2) AS l LEFT JOIN numbers(2) AS r ON l.number = r.number) AS a
FROM numbers(3); -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }

SELECT 'NATURAL against USING';
SELECT number IN (SELECT l.number FROM numbers(2) AS l NATURAL LEFT JOIN numbers(2) AS r) AS a,
       number IN (SELECT l.number FROM numbers(2) AS l LEFT JOIN numbers(2) AS r USING (number)) AS a
FROM numbers(3); -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }

SELECT 'LATERAL against plain subquery';
SELECT number IN (SELECT l.number FROM numbers(2) AS l LEFT JOIN LATERAL (SELECT number FROM numbers(2)) AS r ON 0) AS a,
       number IN (SELECT l.number FROM numbers(2) AS l LEFT JOIN (SELECT number FROM numbers(2)) AS r ON 0) AS a
FROM numbers(3)
SETTINGS enable_lateral_join = 1; -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }
