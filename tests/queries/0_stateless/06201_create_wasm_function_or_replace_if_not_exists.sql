-- `ASTCreateWasmFunctionQuery::formatImpl` prints the two optional clauses that
-- precede the function name only when the parser set the matching flag:
-- `OR REPLACE` between CREATE and FUNCTION, `IF NOT EXISTS` between FUNCTION and
-- the name.
--
-- Expected behaviour source: the "Syntax" section of
-- docs/reference/functions/regular-functions/wasm_udf.mdx, which gives the WASM
-- form as
--     CREATE [OR REPLACE] FUNCTION function_name LANGUAGE WASM
--     FROM 'module_name' [:: 'source_function_name']
--     ARGUMENTS ( [name type[, ...]] | [type[, ...]] ) RETURNS return_type
--     [ABI ...] [DETERMINISTIC] [SHA256_HASH 'hex'] [SETTINGS key = value[, ...]]
-- together with `ParserCreateFunctionQuery::getDocumentation()["CREATE FUNCTION"]`,
-- which documents `CREATE [OR REPLACE] FUNCTION name [ON CLUSTER cluster] ...`
-- for every form of the statement. `IF NOT EXISTS` is the complement of
-- `OR REPLACE` there: both clear `throw_if_exists` in
-- `InterpreterCreateFunctionQuery` (src/Interpreters/InterpreterCreateFunctionQuery.cpp).
--
-- Every statement is handed to formatQuery(), which parses it with ParserQuery
-- and prints the resulting AST. No function is created, no WASM module is loaded
-- and no global state is touched, so the result depends on no setting.
-- Where the printed text is compared with its own re-formatting, the 1 says the
-- clause survives a second parse, i.e. the printed statement is accepted again.

-- Neither flag set: the formatted text carries neither clause.
SELECT formatQuery($$CREATE FUNCTION w LANGUAGE WASM ARGUMENTS (a Int32) RETURNS UInt64 FROM 'mod'$$);

-- `OR REPLACE` only.
SELECT formatQuery($$CREATE OR REPLACE FUNCTION w LANGUAGE WASM ARGUMENTS (a Int32) RETURNS UInt64 FROM 'mod'$$) AS q, formatQuery(q) = q;

-- `IF NOT EXISTS` only, here in front of a name followed by an empty argument
-- list and an explicit source function name.
SELECT formatQuery($$CREATE FUNCTION IF NOT EXISTS w LANGUAGE WASM ARGUMENTS () RETURNS UInt64 FROM 'mod' :: 'fn'$$) AS q, formatQuery(q) = q;

-- The two clauses are mutually exclusive, as in the documented syntax: the
-- parser looks for IF NOT EXISTS only when OR REPLACE was absent
-- (ParserCreateFunctionQuery::parseImpl), so here `IF` is taken for the function
-- name and `NOT` has no continuation.
SELECT formatQuery($$CREATE OR REPLACE FUNCTION IF NOT EXISTS w LANGUAGE WASM ARGUMENTS (a Int32) RETURNS UInt64 FROM 'mod'$$); -- { serverError SYNTAX_ERROR }

-- `OR REPLACE` next to every other optional clause of the WASM form, which the
-- formatter prints after the mandatory ones in its own canonical order.
SELECT formatQuery($$CREATE OR REPLACE FUNCTION w ON CLUSTER c LANGUAGE WASM ARGUMENTS (Int32) RETURNS UInt64 FROM 'mod' ABI ROW_DIRECT DETERMINISTIC SHA256_HASH 'ca' SETTINGS serialization_format = 'CSV'$$) AS q, formatQuery(q) = q;
