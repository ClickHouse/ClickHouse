-- Target shapes of a `DropQuery` AST deserialized from `clickhouse_json`.
-- `ParserDropQuery` produces only the forms documented in `docs/reference/statements/drop.mdx` and
-- `docs/reference/statements/truncate.mdx`:
--   * `DROP [TEMPORARY] TABLE [db1.]name_1[, [db2.]name_2, ...]` is the only form carrying a
--     multi-name target list, and `TEMPORARY` appears only in that table-target branch;
--   * `TRUNCATE [ALL] TABLES FROM db [LIKE '<pattern>']` names a single database and no table;
--   * `DROP VIEW|DICTIONARY [IF EXISTS] [db.]name` always names a table, never a bare database.
-- Every other combination of those fields is parser-impossible: the formatted SQL would not parse
-- back, and `InterpreterDropQuery` would execute something other than what it displays. So
-- `ASTDropQuery::readJSON` must round-trip the documented shapes unchanged and reject the rest with
-- `BAD_ARGUMENTS` at the JSON boundary.

-- ---------------------------------------------------------------------------
-- Documented shapes that the validation must NOT reject.
-- ---------------------------------------------------------------------------
-- The one documented form that combines `TEMPORARY` with a multi-name target list, and therefore
-- carries the list instead of a single table name.
SELECT formatQueryFromJSON(parseQueryToJSON('DROP TEMPORARY TABLE a, b'));
-- `TRUNCATE ALL TABLES FROM <db>` with its `LIKE` filter: a lone database target.
SELECT formatQueryFromJSON(parseQueryToJSON('TRUNCATE ALL TABLES FROM db LIKE ''a%'''));
-- A database target without the view/dictionary flags.
SELECT formatQueryFromJSON(parseQueryToJSON('DROP DATABASE d'));
-- A one-entry target list is below the "multiple names only for DROP" rule, so it is accepted and
-- formats as the documented single-table form.
SELECT formatQueryFromJSON('{"type":"DropQuery","kind":"Drop","database_and_tables":{"type":"ExpressionList","children":[{"type":"TableIdentifier","name":"t"}]}}');

-- ---------------------------------------------------------------------------
-- `TRUNCATE [ALL] TABLES FROM <db>` takes exactly one database target: the documented syntax names
-- `db` and no table, and `InterpreterDropQuery` enumerates that database's tables. A `table` or a
-- `database_and_tables` entry next to it (or a missing database) would be ignored by execution while
-- the formatted SQL keeps naming it.
-- ---------------------------------------------------------------------------
-- No database at all: the only target is a table.
SELECT formatQueryFromJSON('{"type":"DropQuery","kind":"Truncate","table":"t","has_tables":true}'); -- { serverError BAD_ARGUMENTS }
-- A database plus a single table name.
SELECT formatQueryFromJSON('{"type":"DropQuery","kind":"Truncate","database":"db","table":"t","has_tables":true}'); -- { serverError BAD_ARGUMENTS }
-- A database plus a target list.
SELECT formatQueryFromJSON('{"type":"DropQuery","kind":"Truncate","database":"db","has_tables":true,"database_and_tables":{"type":"ExpressionList","children":[{"type":"TableIdentifier","name":"t"}]}}'); -- { serverError BAD_ARGUMENTS }

-- ---------------------------------------------------------------------------
-- `DROP VIEW` and `DROP DICTIONARY` name `[db.]name`; neither has a database-only form. Such an AST
-- is formatted and executed as `DROP DATABASE`, so a payload that claims to name a view or a
-- dictionary would silently drop a whole database.
-- ---------------------------------------------------------------------------
SELECT formatQueryFromJSON('{"type":"DropQuery","kind":"Drop","database":"d","is_view":true}'); -- { serverError BAD_ARGUMENTS }
SELECT formatQueryFromJSON('{"type":"DropQuery","kind":"Drop","database":"d","is_dictionary":true}'); -- { serverError BAD_ARGUMENTS }
