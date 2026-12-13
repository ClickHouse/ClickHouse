-- Statement scan of the Trino dialect parser (ParserTrinoQuery::parseImpl).
--
-- Contract, from the comments of src/Parsers/Trino/ParserTrinoQuery.cpp: one statement ends at a
-- top-level semicolon (bracket nesting is tracked by a depth counter), a statement whose token
-- stream stops before that end is a syntax error, and an INSERT is handed over to the standard
-- parser only for a real inline-data tail -- a top-level VALUES, or a FORMAT followed by a bare
-- format name -- that appears before any top-level SELECT or WITH. Statements are separated by
-- semicolons: docs/en/sql-reference/syntax.md.
--
-- The cases below, in the order in which they appear:
--  1. the WITH that introduces the CTEs of an INSERT ... SELECT marks the statement as a query, so
--     no inline-data tail is looked for and the whole statement is parsed as a query;
--  2. a semicolon inside brackets is not a statement end, so the statement that reaches the parser
--     is the whole bracketed text, which is not valid SQL;
--  3. a closing bracket at depth 0 does not underflow the depth, so the statement still ends at the
--     following top-level semicolon and is reported as one syntax error;
--  4. ARRAY[...] is translated, and a translation that is not valid ClickHouse SQL is reported;
--  5. a token the lexer cannot recognize ends the statement scan before a top-level semicolon and
--     before the end of the input, and is reported with the description of that token. An INSERT is
--     the one statement form whose tokens parseQuery does not pre-scan for lexical errors, so it is
--     the form in which the scan of this parser meets such a token itself.
--
-- Cases 2 to 5 are rejected by the parser, and the error hint of such a statement has to be on the
-- first line of its text -- a leading comment is part of that text -- so these statements carry no
-- comment of their own.
--
-- An INSERT whose FORMAT is followed by a token that is not a bare format name is deliberately not
-- used here: that input reads a stale token reference in the statement scan. The fix and its test
-- are in https://github.com/ClickHouse/ClickHouse/pull/139359.

SET enable_trino_dialect = 1;

DROP TABLE IF EXISTS trino_statement_scan;
CREATE TABLE trino_statement_scan (x Int64) ENGINE = Memory;

SET dialect = 'trino';

INSERT INTO trino_statement_scan WITH 1 AS y SELECT y + 41;
SELECT x FROM trino_statement_scan;

SELECT (1; 2); -- { clientError SYNTAX_ERROR }
SELECT 1); -- { clientError SYNTAX_ERROR }
SELECT ARRAY[1] FROM; -- { clientError SYNTAX_ERROR }
INSERT INTO trino_statement_scan SELECT 1 ! ; -- { clientError SYNTAX_ERROR }

-- None of the rejected statements changed the table.
SELECT count(*) FROM trino_statement_scan;

DROP TABLE trino_statement_scan;
