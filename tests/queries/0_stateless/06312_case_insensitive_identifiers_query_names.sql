-- Tests for `enable_case_insensitive_identifiers` (analyzer only): the QueryTreeBuilder lower-cases
-- identifiers and aliases. This test covers only query-internal names and already-lower-case tables /
-- columns; the database / table / column case-insensitive lookup fallback is added by later tasks.
SET enable_analyzer = 1;

-- Unaliased identifiers and aliases come back lower-cased in the result header.
SELECT 1 AS A, a + 1 FORMAT TSVWithNames SETTINGS enable_case_insensitive_identifiers = 1;
SELECT A AS X, x + 1 FROM (SELECT 1 AS a) FORMAT TSVWithNames SETTINGS enable_case_insensitive_identifiers = 1;
-- Quoted identifiers are lower-cased too.
SELECT 1 AS `MyCol` FORMAT TSVWithNames SETTINGS enable_case_insensitive_identifiers = 1;
-- Off control: case is preserved and the mixed-case reference does not resolve.
SELECT 1 AS Ab, Ab + 1 FORMAT TSVWithNames SETTINGS enable_case_insensitive_identifiers = 0;
SELECT 1 AS A, a + 1 SETTINGS enable_case_insensitive_identifiers = 0; -- { serverError UNKNOWN_IDENTIFIER }

-- CTE, subquery and table aliases referenced in another case.
WITH Cte AS (SELECT 1 AS col) SELECT CTE.col FROM cte FORMAT TSVWithNames SETTINGS enable_case_insensitive_identifiers = 1;
WITH Cte AS (SELECT 1 AS col) SELECT CTE.col FROM cte SETTINGS enable_case_insensitive_identifiers = 0; -- { serverError UNKNOWN_TABLE }
SELECT Sub.x FROM (SELECT 1 AS x) AS SuB FORMAT TSVWithNames SETTINGS enable_case_insensitive_identifiers = 1;
SELECT Num.number FROM numbers(2) AS NUM ORDER BY 1 FORMAT TSVWithNames SETTINGS enable_case_insensitive_identifiers = 1;
SELECT Num.number FROM numbers(2) AS NUM SETTINGS enable_case_insensitive_identifiers = 0; -- { serverError UNKNOWN_IDENTIFIER }

-- Qualified matcher `T.*` with a mixed-case alias `t` (matcher keeps the real column names).
SELECT T.* FROM numbers(2) AS t ORDER BY 1 FORMAT TSVWithNames SETTINGS enable_case_insensitive_identifiers = 1;

-- JOIN ... ON with mixed-case alias qualifiers.
SELECT L.number FROM numbers(2) AS l JOIN numbers(2) AS r ON L.number = R.number ORDER BY 1 FORMAT TSVWithNames SETTINGS enable_case_insensitive_identifiers = 1;
SELECT L.number FROM numbers(2) AS l JOIN numbers(2) AS r ON L.number = R.number SETTINGS enable_case_insensitive_identifiers = 0; -- { serverError UNKNOWN_IDENTIFIER }

-- Lambda parameters: a mixed-case parameter and its use bind; `(X, x)` collapses to a duplicate.
SELECT arrayMap(X -> x + 1, [1, 2, 3]) SETTINGS enable_case_insensitive_identifiers = 1;
SELECT arrayMap(X -> x + 1, [1, 2, 3]) SETTINGS enable_case_insensitive_identifiers = 0; -- { serverError UNKNOWN_IDENTIFIER }
SELECT arrayMap((X, x) -> X + x, [1], [1]) SETTINGS enable_case_insensitive_identifiers = 1; -- { serverError BAD_ARGUMENTS }

-- Named windows in mixed case, including a window that extends another (mixed-case parent name).
SELECT number, count() OVER w AS c FROM numbers(3) WINDOW W AS (ORDER BY number) ORDER BY number FORMAT TSVWithNames SETTINGS enable_case_insensitive_identifiers = 1;
SELECT number, count() OVER w FROM numbers(3) WINDOW W AS (ORDER BY number) SETTINGS enable_case_insensitive_identifiers = 0; -- { serverError BAD_ARGUMENTS }
SELECT number, sum(number) OVER w2 AS s FROM numbers(3) WINDOW W1 AS (ORDER BY number), W2 AS (w1 ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) ORDER BY number FORMAT TSVWithNames SETTINGS enable_case_insensitive_identifiers = 1;

-- A `SETTINGS` clause inside a subquery lowers only that subquery: the outer query is unaffected.
SELECT x FROM (SELECT A AS X FROM (SELECT 1 AS a) SETTINGS enable_case_insensitive_identifiers = 1) FORMAT TSVWithNames;
SELECT X FROM (SELECT A AS X FROM (SELECT 1 AS a) SETTINGS enable_case_insensitive_identifiers = 1); -- { serverError UNKNOWN_IDENTIFIER }

-- Table function arguments are read as written; a subquery inside one is lowered under its own context.
SELECT dummy FROM remote('127.0.0.1', system, one) FORMAT TSVWithNames SETTINGS enable_case_insensitive_identifiers = 1;
SELECT Dummy FROM remote('127.0.0.1', system, one) FORMAT TSVWithNames SETTINGS enable_case_insensitive_identifiers = 1;
SELECT dummy FROM remote('127.0.0.1', system, ONE) SETTINGS enable_case_insensitive_identifiers = 1; -- { serverError UNKNOWN_TABLE }
SELECT x FROM view(SELECT 1 AS X) FORMAT TSVWithNames SETTINGS enable_case_insensitive_identifiers = 1;
SELECT x FROM view(SELECT 1 AS X) SETTINGS enable_case_insensitive_identifiers = 0; -- { serverError UNKNOWN_IDENTIFIER }
