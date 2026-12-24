-- SIMILAR TO patterns that leave a bracket expression, a group or an escape sequence unterminated,
-- and the escaped quantifier metacharacters \* \? \{ \}, which 04051_similar_to does not cover.
-- Expected behaviour: the POSIX / PostgreSQL regular expression grammar. A SIMILAR TO pattern is
-- built from LIKE's % and _ plus the metacharacters listed in SIMILAR_TO_EXCLUDING_LIKE_METACHARS
-- in src/Common/likePatternToRegexp.h, and a backslash always starts an escape sequence.

SELECT '-- A bracket expression that is never closed is not a valid pattern';
SELECT 'x' SIMILAR TO 'a['; -- { serverError CANNOT_COMPILE_REGEXP }
SELECT 'x' SIMILAR TO 'a[^'; -- { serverError CANNOT_COMPILE_REGEXP }
-- A `[` inside an already open bracket expression is a literal member (POSIX), so it neither opens
-- a nested bracket expression nor closes the open one.
SELECT 'x' SIMILAR TO '[ab['; -- { serverError CANNOT_COMPILE_REGEXP }

SELECT '-- A group that is never closed is not a valid pattern';
SELECT 'x' SIMILAR TO 'a('; -- { serverError CANNOT_COMPILE_REGEXP }

SELECT '-- A pattern that ends with the escape character is not a valid pattern';
SELECT 'a' SIMILAR TO 'a\\'; -- { serverError CANNOT_PARSE_ESCAPE_SEQUENCE }

SELECT '-- An escaped quantifier metacharacter is a literal; the unescaped one is a quantifier';
SELECT 'a*' SIMILAR TO 'a\\*';
SELECT 'aaa' SIMILAR TO 'a\\*';
SELECT 'aaa' SIMILAR TO 'a*';
SELECT 'a?' SIMILAR TO 'a\\?';
SELECT 'a' SIMILAR TO 'a\\?';
SELECT 'a' SIMILAR TO 'a?';
SELECT 'a{3}' SIMILAR TO 'a\\{3\\}';
SELECT 'aaa' SIMILAR TO 'a\\{3\\}';
SELECT 'aaa' SIMILAR TO 'a{3}';

SELECT '-- An escape sequence consumes exactly one character: a following _ or % stays a wildcard';
SELECT 'a*xy' SIMILAR TO 'a\\*_%';
SELECT 'axxy' SIMILAR TO 'a\\*_%';

SELECT '-- Inside a bracket expression ( and ? are literal members, so (? is not an extension group';
SELECT '(' SIMILAR TO '[(?]';
SELECT '?' SIMILAR TO '[(?]';
SELECT 'a' SIMILAR TO '[(?]';

SELECT '-- Outside a bracket expression an unknown escape sequence is a literal backslash and the character';
SELECT 'a\\d' SIMILAR TO 'a\\d';
SELECT 'ad' SIMILAR TO 'a\\d';
SELECT 'a5' SIMILAR TO 'a\\d';
