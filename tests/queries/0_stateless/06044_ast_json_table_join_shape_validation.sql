-- `ASTTableJoin::readJSON` rejects the JOIN shapes that `ParserTablesInSelectQuery` cannot produce, so a
-- malformed `clickhouse_json` payload fails closed with `BAD_ARGUMENTS` instead of building a join that
-- formats as SQL which does not parse back, or whose predicate the analyzer silently drops. Every rule
-- checked below mirrors a rule of src/Parsers/ParserTablesInSelectQuery.cpp, and each malformed shape is a
-- `SYNTAX_ERROR` when it is written as SQL instead of as JSON:
--   * `ON` and `USING` are mutually exclusive, and are parsed only for a non-CROSS/comma/PASTE join;
--   * a `NATURAL` join derives its join columns, so it takes neither `ON`/`USING` nor a strictness
--     modifier, and cannot be a `CROSS`/`PASTE` join;
--   * `CROSS`/`PASTE` joins take no strictness modifier, and `SEMI`/`ANTI` are valid only for `LEFT`/`RIGHT`;
--   * `LATERAL` is not supported with `CROSS` and comma joins, and requires `ON`/`USING` otherwise
--     (docs/reference/statements/select/join.mdx, "LATERAL JOIN": `RIGHT`, `FULL`, `PASTE` and `NATURAL`
--     joins are not supported, and `LATERAL` cannot be combined with a `CROSS` or comma join at all).
-- 04350_ast_json_parser_impossible_field_combinations.sql covers three of these guards; this test covers
-- the remaining ones, and the join kinds and strictnesses that must still round-trip.

-- ---------------------------------------------------------------------------
-- Join shapes the validation must NOT reject (they round-trip to equivalent SQL):
-- ---------------------------------------------------------------------------
SELECT formatQueryFromJSON(parseQueryToJSON('SELECT * FROM a, b'));
SELECT formatQueryFromJSON(parseQueryToJSON('SELECT * FROM a PASTE JOIN b'));
SELECT formatQueryFromJSON(parseQueryToJSON('SELECT * FROM a NATURAL JOIN b'));
SELECT formatQueryFromJSON(parseQueryToJSON('SELECT * FROM a SEMI LEFT JOIN b ON a.x = b.y'));
SELECT formatQueryFromJSON(parseQueryToJSON('SELECT * FROM a ANTI RIGHT JOIN b ON a.x = b.y'));
SELECT formatQueryFromJSON(parseQueryToJSON('SELECT * FROM a LEFT JOIN LATERAL (SELECT 1) AS s ON true'));

-- ---------------------------------------------------------------------------
-- `USING` and `ON` together: the formatter emits `USING` and drops the `ON` predicate, so the executed
-- join would not be the one the formatted SQL shows.
-- ---------------------------------------------------------------------------
SELECT formatQueryFromJSON(replace(parseQueryToJSON('SELECT * FROM a INNER JOIN b USING (x)'), '"using_expression_list":', '"on_expression":{"type":"Literal","value":{"field_type":"Bool","value":true}},"using_expression_list":')); -- { serverError BAD_ARGUMENTS }

-- ---------------------------------------------------------------------------
-- A predicate on a CROSS, comma or PASTE join: `QueryTreeBuilder` builds a `CrossJoinNode` and silently
-- drops it, and `CROSS JOIN b ON ...` does not parse back.
-- ---------------------------------------------------------------------------
SELECT formatQueryFromJSON(replace(parseQueryToJSON('SELECT * FROM a CROSS JOIN b'), '"kind":"CROSS"', '"kind":"CROSS","on_expression":{"type":"Literal","value":{"field_type":"Bool","value":true}}')); -- { serverError BAD_ARGUMENTS }
SELECT formatQueryFromJSON(replace(parseQueryToJSON('SELECT * FROM a, b'), '"kind":"COMMA"', '"kind":"COMMA","on_expression":{"type":"Literal","value":{"field_type":"Bool","value":true}}')); -- { serverError BAD_ARGUMENTS }
SELECT formatQueryFromJSON(replace(parseQueryToJSON('SELECT * FROM a PASTE JOIN b'), '"kind":"PASTE"', '"kind":"PASTE","on_expression":{"type":"Literal","value":{"field_type":"Bool","value":true}}')); -- { serverError BAD_ARGUMENTS }

-- ---------------------------------------------------------------------------
-- A predicate on a NATURAL join: its columns are derived from the common column names during analysis,
-- and the formatter has nowhere to print the predicate.
-- ---------------------------------------------------------------------------
SELECT formatQueryFromJSON(replace(parseQueryToJSON('SELECT * FROM a NATURAL JOIN b'), '"is_natural":true', '"is_natural":true,"on_expression":{"type":"Literal","value":{"field_type":"Bool","value":true}}')); -- { serverError BAD_ARGUMENTS }

-- ---------------------------------------------------------------------------
-- A strictness modifier on a CROSS or PASTE join ("You must not specify ANY or ALL for CROSS JOIN.").
-- ---------------------------------------------------------------------------
SELECT formatQueryFromJSON(replace(parseQueryToJSON('SELECT * FROM a CROSS JOIN b'), '"kind":"CROSS"', '"strictness":"ANY","kind":"CROSS"')); -- { serverError BAD_ARGUMENTS }
SELECT formatQueryFromJSON(replace(parseQueryToJSON('SELECT * FROM a PASTE JOIN b'), '"kind":"PASTE"', '"strictness":"ALL","kind":"PASTE"')); -- { serverError BAD_ARGUMENTS }

-- ---------------------------------------------------------------------------
-- SEMI/ANTI strictness on a kind other than LEFT/RIGHT ("SEMI|ANTI JOIN should be LEFT or RIGHT.").
-- ---------------------------------------------------------------------------
SELECT formatQueryFromJSON(replace(parseQueryToJSON('SELECT * FROM a INNER JOIN b ON a.x = b.y'), '"kind":"INNER"', '"strictness":"SEMI","kind":"INNER"')); -- { serverError BAD_ARGUMENTS }
SELECT formatQueryFromJSON(replace(parseQueryToJSON('SELECT * FROM a FULL JOIN b ON a.x = b.y'), '"kind":"FULL"', '"strictness":"ANTI","kind":"FULL"')); -- { serverError BAD_ARGUMENTS }

-- ---------------------------------------------------------------------------
-- A NATURAL join with a strictness modifier, or with the CROSS/PASTE kind.
-- ---------------------------------------------------------------------------
SELECT formatQueryFromJSON(replace(parseQueryToJSON('SELECT * FROM a NATURAL JOIN b'), '"kind":"INNER"', '"strictness":"ANY","kind":"INNER"')); -- { serverError BAD_ARGUMENTS }
SELECT formatQueryFromJSON(replace(parseQueryToJSON('SELECT * FROM a NATURAL JOIN b'), '"kind":"INNER"', '"kind":"CROSS"')); -- { serverError BAD_ARGUMENTS }
SELECT formatQueryFromJSON(replace(parseQueryToJSON('SELECT * FROM a NATURAL JOIN b'), '"kind":"INNER"', '"kind":"PASTE"')); -- { serverError BAD_ARGUMENTS }

-- ---------------------------------------------------------------------------
-- A LATERAL join with the CROSS or comma kind, and a LATERAL join without `ON`/`USING` (the parser
-- requires the mandatory `ON true`, so such a join would format as SQL that does not parse back).
-- ---------------------------------------------------------------------------
SELECT formatQueryFromJSON(replace(parseQueryToJSON('SELECT * FROM a CROSS JOIN b'), '"kind":"CROSS"', '"kind":"CROSS","lateral":true')); -- { serverError BAD_ARGUMENTS }
SELECT formatQueryFromJSON(replace(parseQueryToJSON('SELECT * FROM a, b'), '"kind":"COMMA"', '"kind":"COMMA","lateral":true')); -- { serverError BAD_ARGUMENTS }
SELECT formatQueryFromJSON(replace(parseQueryToJSON('SELECT * FROM a LEFT JOIN LATERAL (SELECT 1) AS s ON true'), ',"on_expression":{"type":"Literal","value":{"field_type":"Bool","value":true}}', '')); -- { serverError BAD_ARGUMENTS }
