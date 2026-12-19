-- Column shapes that reach the haystack/needle dispatch of `FunctionsStringSearch`
-- (src/Functions/FunctionsStringSearch.h): a *constant* `Enum` haystack, a non-constant
-- `Enum` haystack of both widths, the ESCAPE argument of `LIKE`, a `FixedString`
-- haystack and a constant haystack with a non-constant needle.
-- Expected values follow the `FunctionDocumentation` blocks of the functions:
-- `position` (src/Functions/position.cpp) returns the 1-based byte offset of the
-- needle, or 0 when it is absent; `locate` (src/Functions/locate.cpp) has the
-- MySQL-compatible argument order `locate(needle, haystack[, start_pos])`;
-- `countSubstrings` (src/Functions/countSubstrings.cpp) returns the number of
-- occurrences; `like` (src/Functions/like.cpp) returns 0 or 1.

-- A *constant* `Enum` haystack. The `Enum` fast path is only taken for a non-constant
-- haystack, so this falls back to the unchanged `castColumn(..., String)` path. Only the
-- `position` family can show it: it is the only implementation that keeps its constant
-- arguments (`PositionImpl::use_default_implementation_for_constants = false`), every
-- other one has the all-constant call folded before the dispatch.
SELECT position(CAST('abc', 'Enum8(''abc'' = 1, ''xyz'' = 2)'), 'b');
SELECT position(CAST('abc', 'Enum8(''abc'' = 1)'), 'q');
SELECT position(CAST('abc', 'Enum16(''abc'' = 1000)'), 'c');
SELECT positionCaseInsensitive(CAST('ABC', 'Enum8(''ABC'' = 1)'), 'bc');
SELECT positionUTF8(CAST('жабаж', 'Enum8(''жабаж'' = 1)'), 'аб');
SELECT positionCaseInsensitiveUTF8(CAST('ЖАБАЖ', 'Enum8(''ЖАБАЖ'' = 1)'), 'аб');
SELECT position(CAST('abcabc', 'Enum8(''abcabc'' = 1)'), 'b', 4);
SELECT position(CAST('abc', 'Enum8(''abc'' = 1)'), 'b', 3);
SELECT locate('b', CAST('abc', 'Enum8(''abc'' = 1)'))
SETTINGS function_locate_has_mysql_compatible_argument_order = 1;

-- A non-constant `Enum` haystack of either width. A single row has no more rows than
-- distinct names, so the per-row path is used; eight rows over two names use the
-- deduplicated-name path and map the two results back per row (4 * 2 + 4 * 0 = 8).
SELECT position(materialize(CAST('abc', 'Enum8(''abc'' = 1)')), 'b');
SELECT position(materialize(CAST('abc', 'Enum16(''abc'' = 1000)')), 'c');
SELECT sum(position(CAST(if(number % 2, 'abc', 'xyz'), 'Enum8(''abc'' = 1, ''xyz'' = 2)'), 'b'))
FROM numbers(8);

-- The ESCAPE argument of `LIKE`: the escape character makes the following `%` literal.
SELECT 'a%b' LIKE 'a!%b' ESCAPE '!';
SELECT 'ab' LIKE 'a!%b' ESCAPE '!';
SELECT materialize('a%b') LIKE 'a!%b' ESCAPE '!';
SELECT 'a%b' LIKE 'a!%b' ESCAPE '!!'; -- { serverError BAD_ARGUMENTS }
SELECT 'a%b' LIKE 'a!%b' ESCAPE 'ё'; -- { serverError BAD_ARGUMENTS }

-- A `FixedString` haystack with a constant needle, and with a non-constant needle.
SELECT like(materialize(CAST('abc', 'FixedString(3)')), 'a%');
SELECT like(materialize(CAST('abc', 'FixedString(3)')), materialize('a%'));

-- A constant haystack with a non-constant needle.
SELECT position('abcabc', materialize('b'));
SELECT countSubstrings('abcabc', materialize('b'));
SELECT like('abcabc', materialize('a%'));
