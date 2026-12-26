-- Coverage for the two cross-field rules at the end of `ASTQueryWithOutput::readOutputOptionsJSON`
-- (src/Parsers/ASTQueryWithOutput.cpp) and for the numeric value categories that its
-- `compression_level` check accepts.
--
-- `formatQueryFromJSON` is documented to take "a JSON representation of a SQL AST (as produced by
-- `parseQueryToJSON`)" -- see the FunctionDocumentation block in src/Functions/formatQueryFromJSON.cpp
-- and docs/reference/functions/regular-functions/other-functions.mdx#formatQueryFromJSON. So every
-- output-option shape `ParserQueryWithOutput` can produce must round-trip, while a shape it can never
-- produce must fail closed with BAD_ARGUMENTS instead of deserializing into an AST whose option the
-- next format silently drops.
--
-- 04327_ast_json_dml_output_options.sql already covers the per-field *node type* checks, and
-- 04320_ast_json_review_hardening.sql states the two cross-field rules but reaches them only for
-- `is_outfile_append`: its other payloads put an `Identifier` in a slot `readChildOfType<ASTLiteral>`
-- rejects first, so they never get as far as the cross-field check. This test covers the accepted
-- *value categories* of `compression_level` and both cross-field rules with well-typed literals.

-- ---------------------------------------------------------------------------
-- `compression_level` is parsed by `ParserNumber`, which produces a UInt64, an Int64 (for a negative
-- level) or a Float64 literal; the JSON reader accepts exactly those three `Field` categories.
-- UInt64 already round-trips in 04327, so check the other two. Each row prints the SQL restored from
-- the JSON AST and compares it with formatting the very same query straight from SQL.
-- ---------------------------------------------------------------------------
WITH 'SELECT 1 INTO OUTFILE \'f\' COMPRESSION \'gz\' LEVEL -3' AS q
SELECT formatQueryFromJSON(parseQueryToJSON(q)) AS from_json, from_json = formatQuerySingleLine(q) AS same_as_sql;
WITH 'SELECT 1 INTO OUTFILE \'f\' COMPRESSION \'gz\' LEVEL 1.5' AS q
SELECT formatQueryFromJSON(parseQueryToJSON(q)) AS from_json, from_json = formatQuerySingleLine(q) AS same_as_sql;

-- ---------------------------------------------------------------------------
-- `compression`, `compression_level` and the APPEND / TRUNCATE / AND STDOUT flags are emitted by
-- `formatImpl` only inside the `INTO OUTFILE` branch, so without `out_file` they would be restored
-- and then dropped on the next format. Each one is rejected on its own (APPEND already in 04320):
-- ---------------------------------------------------------------------------
SELECT formatQueryFromJSON('{"type":"ShowTablesQuery","compression":{"type":"Literal","value":{"field_type":"String","value":"gz"}}}'); -- { serverError BAD_ARGUMENTS }
SELECT formatQueryFromJSON('{"type":"ShowTablesQuery","compression_level":{"type":"Literal","value":{"field_type":"UInt64","value":3}}}'); -- { serverError BAD_ARGUMENTS }
SELECT formatQueryFromJSON('{"type":"ShowTablesQuery","is_outfile_truncate":true}'); -- { serverError BAD_ARGUMENTS }
SELECT formatQueryFromJSON('{"type":"ShowTablesQuery","is_into_outfile_with_stdout":true}'); -- { serverError BAD_ARGUMENTS }

-- ---------------------------------------------------------------------------
-- The LEVEL clause is formatted only inside the `compression` branch, so a `compression_level`
-- without `compression` is rejected even when `out_file` is present:
-- ---------------------------------------------------------------------------
SELECT formatQueryFromJSON('{"type":"ShowTablesQuery","out_file":{"type":"Literal","value":{"field_type":"String","value":"f"}},"compression_level":{"type":"Literal","value":{"field_type":"UInt64","value":3}}}'); -- { serverError BAD_ARGUMENTS }

-- ---------------------------------------------------------------------------
-- Control: the full option set (OUTFILE + APPEND + AND STDOUT + COMPRESSION + LEVEL + FORMAT) still
-- deserializes unchanged.
-- ---------------------------------------------------------------------------
WITH 'SELECT 1 INTO OUTFILE \'f\' APPEND AND STDOUT COMPRESSION \'gz\' LEVEL 3 FORMAT CSV' AS q
SELECT formatQueryFromJSON(parseQueryToJSON(q)) AS from_json, from_json = formatQuerySingleLine(q) AS same_as_sql;
