-- The Trino dialect translates `json_extract` and `json_size` with a simple constant
-- JSONPath into `JSONExtractRaw`/`JSONLength`; Trino array indexes are 0-based and
-- ClickHouse ones are 1-based, so an index is shifted by one.
-- Documented in docs/concepts/features/configuration/settings/alternative-query-languages.mdx,
-- section "Trino SQL": "the path functions (json_extract, json_extract_scalar, json_value,
-- json_query, json_exists, json_size) are translated to their ClickHouse counterparts".
-- A path the simple parser does not accept is reported as NOT_IMPLEMENTED instead of being
-- translated into something with other semantics (same contract as for a non-constant path
-- in 05020_trino_dialect_errors and for a wildcard path in 05046_trino_dialect_review_regressions).
-- This test covers the rejecting side of every decision of `tryParseSimpleJSONPath`
-- (src/Parsers/Trino/TrinoFunctionMapper.cpp).
-- The translation runs in the parser, so each rejection is a client error, and its hint has to
-- stay on the statement line with no comment line in front of it: the hint of a parser-thrown
-- error is looked up on the first unparsed line only (as noted in 05046).

SET enable_trino_dialect = 1;
SET dialect = 'trino';

SELECT '-- accepted paths';
-- two dotted members, then a 0-based array index: Trino [1] is the second element
SELECT json_extract('{"p": {"q": [11, 22]}}', '$.p.q[1]');
-- a double-quoted member key with a space in it, followed by a dotted member
SELECT json_extract('{"k l": {"m": 3}}', '$["k l"].m');
-- the single-quoted spelling of the same bracket form
SELECT json_extract('{"k l": 5}', '$[''k l'']');
-- json_size returns the number of elements of the addressed array
SELECT json_size('{"p": {"q": [11, 22, 33]}}', '$.p.q');

SELECT '-- rejected paths';
SELECT json_extract('{"p": 1}', 42); -- { clientError NOT_IMPLEMENTED } # the path is a literal, but not a string one
SELECT json_extract('{"p": 1}', ''); -- { clientError NOT_IMPLEMENTED } # the empty path
SELECT json_extract('{"p": 1}', 'p'); -- { clientError NOT_IMPLEMENTED } # no `$` root at the start
SELECT json_extract('{"p": 1}', '$.'); -- { clientError NOT_IMPLEMENTED } # a `.` with no member name after it
SELECT json_extract('{"p": 1}', '$p'); -- { clientError NOT_IMPLEMENTED } # a step that is neither `.member` nor `[...]`
SELECT json_extract('{"p": 1}', '$['); -- { clientError NOT_IMPLEMENTED } # a `[` at the very end of the path
SELECT json_extract('{"p": 1}', '$["pq'); -- { clientError NOT_IMPLEMENTED } # a quoted member key that is never closed
SELECT json_size('{"p": 1}', '$["p\\q"]'); -- { clientError NOT_IMPLEMENTED } # an escape in a member key: a Trino path, but not a simple one
SELECT json_size('{"p": 1}', '$["pq".]'); -- { clientError NOT_IMPLEMENTED } # the closing quote of a member key is not followed by `]`
SELECT json_size('{"p": 1}', '$[0'); -- { clientError NOT_IMPLEMENTED } # an array index that runs to the end of the path
SELECT json_size('{"p": 1}', '$[0x]'); -- { clientError NOT_IMPLEMENTED } # an array index that is not followed by `]`
