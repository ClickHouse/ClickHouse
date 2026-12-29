-- The body of a PROJECTION is parsed by ParserProjectionSelectQuery. Every optional clause of that
-- body (WITH, SELECT, WHERE, ORDER BY) is introduced by a keyword and must be followed by an
-- expression list; when the keyword is there but the list is missing, the projection declaration,
-- and with it the whole CREATE TABLE, must stay unparseable. A body that uses all of those clauses
-- at once must parse and must survive a format round trip with the same structure.
-- The query is parsed on the server by formatQueryOrNull, which returns NULL when the query cannot
-- be parsed: docs/reference/functions/regular-functions/other-functions.mdx ("formatQueryOrNull").

-- WITH without an expression list.
SELECT 'with_without_list', formatQueryOrNull(
    'CREATE TABLE t (a Int, b Int, PROJECTION p (WITH)) ENGINE = MergeTree ORDER BY a') IS NULL;

-- A body that does not start with the SELECT keyword.
SELECT 'no_select_keyword', formatQueryOrNull(
    'CREATE TABLE t (a Int, b Int, PROJECTION p (1)) ENGINE = MergeTree ORDER BY a') IS NULL;

-- SELECT without an expression list.
SELECT 'select_without_list', formatQueryOrNull(
    'CREATE TABLE t (a Int, b Int, PROJECTION p (SELECT)) ENGINE = MergeTree ORDER BY a') IS NULL;

-- WHERE without an expression.
SELECT 'where_without_expression', formatQueryOrNull(
    'CREATE TABLE t (a Int, b Int, PROJECTION p (SELECT a WHERE)) ENGINE = MergeTree ORDER BY a') IS NULL;

-- ORDER BY without an expression list.
SELECT 'order_by_without_list', formatQueryOrNull(
    'CREATE TABLE t (a Int, b Int, PROJECTION p (SELECT a ORDER BY)) ENGINE = MergeTree ORDER BY a') IS NULL;

-- A body that uses WITH, SELECT, WHERE, GROUP BY and two ORDER BY expressions parses, and
-- formatting it is idempotent: more than one ORDER BY expression is kept as a tuple sorting key,
-- which must print back as the same list of keys.
WITH 'CREATE TABLE t (a Int, b Int, PROJECTION p (WITH 1 AS c SELECT a + c, sum(b) WHERE a > 0 GROUP BY a ORDER BY a, b)) ENGINE = MergeTree ORDER BY a' AS q
SELECT 'all_clauses', formatQueryOrNull(q) IS NOT NULL, formatQueryOrNull(formatQueryOrNull(q)) = formatQueryOrNull(q);

-- A single ORDER BY expression is kept as it is and round trips as well.
WITH 'CREATE TABLE t (a Int, b Int, PROJECTION p (SELECT a, b ORDER BY a)) ENGINE = MergeTree ORDER BY a' AS q
SELECT 'single_order_by', formatQueryOrNull(q) IS NOT NULL, formatQueryOrNull(formatQueryOrNull(q)) = formatQueryOrNull(q);

-- The formatted form of the body shows each clause that was parsed.
WITH 'CREATE TABLE t (a Int, b Int, PROJECTION p (WITH 1 AS c SELECT a + c, sum(b) WHERE a > 0 GROUP BY a ORDER BY a, b)) ENGINE = MergeTree ORDER BY a' AS q
SELECT formatQueryOrNull(q);
