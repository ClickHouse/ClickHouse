-- The parser and the formatter of `CREATE AGGREGATE FUNCTION ... LANGUAGE WASM`. No module is necessary.

SELECT formatQuerySingleLine('CREATE AGGREGATE FUNCTION f LANGUAGE WASM FROM \'m\' ARGUMENTS (x Int64) STATE Int64') FORMAT TSVRaw;
SELECT formatQuerySingleLine('CREATE AGGREGATE FUNCTION f LANGUAGE WASM FROM \'m\' :: \'prefix\' ARGUMENTS (x Float64) STATE Tuple(Float64, UInt64) RETURNS Float64') FORMAT TSVRaw;
SELECT formatQuerySingleLine('CREATE AGGREGATE FUNCTION f LANGUAGE WASM FROM \'m\' ARGUMENTS (s String) RETURNS UInt64') FORMAT TSVRaw;
SELECT formatQuerySingleLine('CREATE OR REPLACE AGGREGATE FUNCTION f LANGUAGE WASM FROM \'m\' ARGUMENTS (x Int64) STATE Int64') FORMAT TSVRaw;
SELECT formatQuerySingleLine('CREATE AGGREGATE FUNCTION IF NOT EXISTS f LANGUAGE WASM FROM \'m\' ARGUMENTS (x Int64) STATE Int64') FORMAT TSVRaw;

-- The clauses before `SETTINGS` can be in any order.
SELECT formatQuerySingleLine('CREATE AGGREGATE FUNCTION f LANGUAGE WASM DETERMINISTIC RETURNS Float64 STATE Tuple(Float64, UInt64) ABI BUFFERED_V1 ARGUMENTS (x Float64) FROM \'m\' SETTINGS serialization_format = \'RowBinary\'') FORMAT TSVRaw;

-- The formatted query has the same meaning.
SELECT formatQuerySingleLine(formatQuerySingleLine('CREATE AGGREGATE FUNCTION f LANGUAGE WASM FROM \'m\' :: \'prefix\' ARGUMENTS (x Float64, w Float64) STATE Tuple(Float64, UInt64) RETURNS Float64 ABI BUFFERED_V1 DETERMINISTIC SETTINGS serialization_format = \'RowBinary\'')) FORMAT TSVRaw;

-- The AST JSON keeps `AGGREGATE`, `STATE` and `RETURNS`.
SELECT formatQueryFromJSON(parseQueryToJSON('CREATE AGGREGATE FUNCTION f LANGUAGE WASM FROM \'m\' ARGUMENTS (x Int64) STATE Int64')) FORMAT TSVRaw;
SELECT formatQueryFromJSON(parseQueryToJSON('CREATE AGGREGATE FUNCTION f LANGUAGE WASM FROM \'m\' ARGUMENTS (s String) RETURNS UInt64')) FORMAT TSVRaw;
SELECT formatQueryFromJSON(parseQueryToJSON('CREATE AGGREGATE FUNCTION f LANGUAGE WASM FROM \'m\' :: \'prefix\' ARGUMENTS (x Float64) STATE Tuple(Float64, UInt64) RETURNS Float64')) FORMAT TSVRaw;

-- `RETURNS` is necessary when `STATE` is omitted.
SELECT formatQuery('CREATE AGGREGATE FUNCTION f LANGUAGE WASM FROM \'m\' ARGUMENTS (x Int64)'); -- { serverError SYNTAX_ERROR }
-- `STATE` is only for aggregate functions.
SELECT formatQuery('CREATE FUNCTION f LANGUAGE WASM FROM \'m\' ARGUMENTS (x Int64) STATE Int64 RETURNS Int64'); -- { serverError SYNTAX_ERROR }
-- An aggregate function cannot be a lambda or an executable function.
SELECT formatQuery('CREATE AGGREGATE FUNCTION f AS x -> x'); -- { serverError SYNTAX_ERROR }
SELECT formatQuery('CREATE AGGREGATE FUNCTION f LANGUAGE WASM FROM \'m\' ARGUMENTS (x Int64) STATE Int64 STATE Int64'); -- { serverError SYNTAX_ERROR }
