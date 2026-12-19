-- `arrayExists` evaluates the lambda for every element, so a malformed constant pattern (a trailing
-- backslash, as in `'a\\'`) always raises `CANNOT_PARSE_ESCAPE_SEQUENCE`. The `OR` chain produced by
-- `optimize_rewrite_array_exists_like_to_or` would skip that branch under short-circuit evaluation
-- (here `s LIKE '%'` is always true) and return a result instead, so such patterns must not be rewritten.

SET enable_analyzer = 1;
SET short_circuit_function_evaluation = 'force_enable';

SELECT '-- trailing escape, not rewritten';
SELECT count() FROM (SELECT materialize('x') AS s) WHERE s LIKE SOME(['%', 'a\\']) SETTINGS optimize_rewrite_array_exists_like_to_or = 0; -- { serverError CANNOT_PARSE_ESCAPE_SEQUENCE }
SELECT count() FROM (SELECT materialize('x') AS s) WHERE s LIKE SOME(['%', 'a\\']) SETTINGS optimize_rewrite_array_exists_like_to_or = 1; -- { serverError CANNOT_PARSE_ESCAPE_SEQUENCE }
SELECT count() FROM (SELECT materialize('x') AS s) WHERE s ILIKE SOME(['%', 'a\\\\\\']) SETTINGS optimize_rewrite_array_exists_like_to_or = 1; -- { serverError CANNOT_PARSE_ESCAPE_SEQUENCE }
SELECT count() FROM (SELECT materialize('x') AS s) WHERE arrayExists(x -> s LIKE x, ['%', 'a\\']) SETTINGS optimize_rewrite_array_exists_like_to_or = 1; -- { serverError CANNOT_PARSE_ESCAPE_SEQUENCE }

SET optimize_rewrite_array_exists_like_to_or = 1;

EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT count() FROM (SELECT materialize('x') AS s) WHERE s LIKE SOME(['%', 'a\\']);
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT count() FROM (SELECT materialize('x') AS s) WHERE s ILIKE SOME(['%', 'a\\\\\\']);

SELECT '-- escaped backslash and unknown escape are valid, rewritten';
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT count() FROM (SELECT materialize('x') AS s) WHERE s LIKE SOME(['%', 'a\\\\']);
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT count() FROM (SELECT materialize('x') AS s) WHERE s LIKE SOME(['%', '_\\a']);
SELECT count() FROM (SELECT materialize('x') AS s) WHERE s LIKE SOME(['%', 'a\\\\']);
SELECT count() FROM (SELECT materialize('x\\y') AS s) WHERE s LIKE SOME(['x\\\\y', '\\a%']);
