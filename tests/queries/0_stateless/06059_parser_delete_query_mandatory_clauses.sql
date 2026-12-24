-- The lightweight DELETE grammar is
--   DELETE FROM [db.]table [ON CLUSTER cluster] [IN PARTITION expr1 [, expr2 ...]] WHERE expr
-- see the DELETE syntax block of ParserDeleteQuery::getDocumentation() in
-- src/Parsers/ParserDeleteQuery.cpp. This test checks that every part the grammar
-- makes mandatory is really required: formatQueryOrNull() runs the parser of the
-- server and returns NULL for a statement that does not parse.

-- With implicit_select = 1, ParserQueryWithOutput reads `DELETE x` as
-- `SELECT DELETE AS x`, so the DELETE parser would never see these statements.
SET implicit_select = 0;

-- FROM is mandatory.
SELECT 'no FROM', formatQueryOrNull('DELETE x') IS NULL;

-- The table is an identifier, not a literal.
SELECT 'table is a literal', formatQueryOrNull('DELETE FROM 1 WHERE 1') IS NULL;

-- ON is only allowed as ON CLUSTER <name>.
SELECT 'ON without CLUSTER', formatQueryOrNull('DELETE FROM t ON WHERE 1') IS NULL;

-- IN PARTITION needs at least one partition expression.
SELECT 'IN PARTITION without an expression', formatQueryOrNull('DELETE FROM t IN PARTITION WHERE 1') IS NULL;

-- WHERE is mandatory ...
SELECT 'no WHERE', formatQueryOrNull('DELETE FROM t') IS NULL;

-- ... and it needs an expression.
SELECT 'WHERE without an expression', formatQueryOrNull('DELETE FROM t WHERE') IS NULL;

-- An alias on the predicate is not allowed, not even inside parentheses.
SELECT 'alias in the predicate', formatQueryOrNull('DELETE FROM t WHERE (1 AS y)') IS NULL;

-- SETTINGS needs a settings list.
SELECT 'SETTINGS without a name', formatQueryOrNull('DELETE FROM t WHERE 1 SETTINGS =2') IS NULL;

-- The complete grammar is accepted, with one and with several partition expressions.
SELECT formatQuery('DELETE FROM t IN PARTITION 5 WHERE x');
SELECT formatQuery('DELETE FROM db.t ON CLUSTER c IN PARTITION 1, 2 WHERE x = 1 SETTINGS mutations_sync = 2');
