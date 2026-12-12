-- Syntax acceptance matrix for the session-scoped hypothetical objects used by EXPLAIN WHATIF.
-- The grammar is the `.syntax` block of ParserHypotheticalObjectQuery::getDocumentation()
-- (src/Parsers/WhatIf/ParserHypotheticalObjectQuery.cpp), rendered as
-- docs/en/reference/statements/hypothetical-{index,projection}.mdx:
--   CREATE HYPOTHETICAL INDEX [IF NOT EXISTS] name ON [db.]table (expr) TYPE type [GRANULARITY n]
--   DROP HYPOTHETICAL INDEX [IF EXISTS] name ON [db.]table
--   CREATE HYPOTHETICAL PROJECTION [IF NOT EXISTS] name ON [db.]table (SELECT ...)
--   DROP HYPOTHETICAL PROJECTION [IF EXISTS] name ON [db.]table
--   DROP ALL HYPOTHETICAL INDEXES | DROP ALL HYPOTHETICAL PROJECTIONS
-- Each mandatory element of the grammar is checked by dropping or corrupting exactly that one
-- element: the result must no longer be a hypothetical-object statement.
--
-- formatQuerySingleLineOrNull() runs the full parser registry (src/Parsers/registerParsers.cpp)
-- on its argument server-side and returns NULL when no registered parser accepts the string, so a
-- rejected form prints 1 and an accepted form prints its canonical text. Nothing here is analysed
-- or executed, so no table has to exist and the names below are deliberately not created.

-- Accepted: the documented forms round-trip to their canonical text.
-- An index expression prints without the surrounding bracket, exactly as in CREATE INDEX
-- (see 04502_inconsistent_ast_create_index_expr_paren_round_trip), and GRANULARITY is always shown.
SELECT formatQuerySingleLine('CREATE HYPOTHETICAL INDEX i ON t (b) TYPE minmax GRANULARITY 1');
SELECT formatQuerySingleLine('CREATE HYPOTHETICAL INDEX IF NOT EXISTS i ON db.t (b % 7) TYPE set(8)');
SELECT formatQuerySingleLine('CREATE HYPOTHETICAL PROJECTION p ON t (SELECT a ORDER BY a)');
SELECT formatQuerySingleLine('DROP HYPOTHETICAL INDEX IF EXISTS i ON db.t');
SELECT formatQuerySingleLine('DROP HYPOTHETICAL PROJECTION p ON t');
SELECT formatQuerySingleLine('DROP ALL HYPOTHETICAL INDEXES');
SELECT formatQuerySingleLine('DROP ALL HYPOTHETICAL PROJECTIONS');

-- Rejected, CREATE: the object name must be an identifier, ON is mandatory, the table must be an
-- identifier, and an index needs its declaration body.
SELECT 'create_name_not_identifier', formatQuerySingleLineOrNull('CREATE HYPOTHETICAL INDEX 1 ON t (b) TYPE minmax') IS NULL;
SELECT 'create_without_on', formatQuerySingleLineOrNull('CREATE HYPOTHETICAL INDEX i t (b) TYPE minmax') IS NULL;
SELECT 'create_table_not_identifier', formatQuerySingleLineOrNull('CREATE HYPOTHETICAL INDEX i ON 1 (b) TYPE minmax') IS NULL;
SELECT 'create_index_without_declaration', formatQuerySingleLineOrNull('CREATE HYPOTHETICAL INDEX i ON t') IS NULL;

-- Rejected, DROP: the same three mandatory elements, plus DROP ALL, which exists only for
-- hypothetical objects and must therefore keep the HYPOTHETICAL keyword.
SELECT 'drop_all_without_hypothetical', formatQuerySingleLineOrNull('DROP ALL INDEXES') IS NULL;
SELECT 'drop_name_not_identifier', formatQuerySingleLineOrNull('DROP HYPOTHETICAL INDEX 1 ON t') IS NULL;
SELECT 'drop_without_on', formatQuerySingleLineOrNull('DROP HYPOTHETICAL INDEX i t') IS NULL;
SELECT 'drop_table_not_identifier', formatQuerySingleLineOrNull('DROP HYPOTHETICAL INDEX i ON 1') IS NULL;
