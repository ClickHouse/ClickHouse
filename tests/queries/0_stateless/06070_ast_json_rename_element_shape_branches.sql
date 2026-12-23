-- Tests the rename-element shape handling of `ASTRenameQuery::readJSON`
-- (src/Parsers/ASTRenameQuery.cpp) on hand-written `clickhouse_json` payloads.
--
-- Expected behaviour source: `formatQueryFromJSON` in
-- docs/reference/functions/regular-functions/other-functions.mdx, which formats a JSON AST back
-- into a SQL query string, together with the deserializer contract stated in the source: the
-- optional `*_ast` identifier children are preferred "when present" and the deserializer falls
-- "back to building plain identifiers from the strings otherwise"
-- (src/Parsers/ASTRenameQuery.cpp:70-74), while an element that does not supply the identifiers
-- the chosen `RENAME` form needs must be rejected with `BAD_ARGUMENTS` rather than reach the
-- formatter, which dereferences those pointers (src/Parsers/ASTRenameQuery.cpp:102-107).
--
-- `parseQueryToJSON` always emits the `*_ast` children next to the name strings, and it always
-- emits a complete element, so a round-trip exercises neither the string fallback nor the
-- per-form identifier checks. The payloads below are written by hand to reach them.

-- The string fallback: with no `*_ast` child present, the non-empty `from_*`/`to_*` strings
-- alone must build the rename targets of each form.
SELECT formatQueryFromJSON('{"type":"RenameQuery","database":false,"elements":[{"from_database":"src_db","from_table":"src_tbl","to_database":"dst_db","to_table":"dst_tbl"}]}');
SELECT formatQueryFromJSON('{"type":"RenameQuery","database":true,"elements":[{"from_database":"src_db","to_database":"dst_db"}]}');
SELECT formatQueryFromJSON('{"type":"RenameQuery","exchange":true,"database":false,"elements":[{"from_database":"d1","from_table":"t1","to_database":"d2","to_table":"t2"}]}');

-- A JSON `null` in place of a rename element is not an object and must be rejected.
SELECT formatQueryFromJSON('{"type":"RenameQuery","database":false,"elements":[null]}'); -- { serverError BAD_ARGUMENTS }

-- `RENAME DATABASE` needs both database identifiers: neither a missing `from_database` nor a
-- missing `to_database` may fall through to the formatter.
SELECT formatQueryFromJSON('{"type":"RenameQuery","database":true,"elements":[{"to_database":"b"}]}'); -- { serverError BAD_ARGUMENTS }
SELECT formatQueryFromJSON('{"type":"RenameQuery","database":true,"elements":[{"from_database":"a"}]}'); -- { serverError BAD_ARGUMENTS }

-- The table form needs both table identifiers, likewise.
SELECT formatQueryFromJSON('{"type":"RenameQuery","database":false,"elements":[{"from_table":"a"}]}'); -- { serverError BAD_ARGUMENTS }
