-- `match` compiles a pattern to a bit stream program (src/Common/RegexpJIT/BitstreamProgram.cpp,
-- `tryCompileToBitstreamProgram`) only after RE2 has parsed and simplified it. A pattern that RE2
-- cannot parse, and one that RE2 parses but cannot simplify, leave the compiler without a program.
-- `match` then falls back to the general engine, which refuses both patterns as well: the queries
-- report a normal error instead of crashing. 06137 covers the patterns that the size limit refuses
-- before they are parsed, and 04489 the ones that only the general engine sees.

SET compile_regular_expressions = 1;
SET compile_regular_expressions_to_bitstreams = 1;
SET min_count_to_compile_regular_expression = 0;

-- A pattern that the compiler accepts answers as documented: `.` matches the line break
-- (docs/reference/functions/regular-functions/string-search-functions.mdx, `## match`),
-- so only the row without a character between `a` and `b` does not match. The haystacks are built
-- with `char` so that no string literal escaping is involved: the first one is the three bytes
-- `a`, LF, `b`, and the second column asserts that this is the row the line break makes match.
SELECT countIf(match(s, 'a.b')) AS matches,
       countIf(s = char(97, 10, 98) AND match(s, 'a.b')) AS line_break_matches
FROM (SELECT arrayJoin([char(97, 10, 98), char(97, 120, 98), char(97, 98)]) AS s);

-- RE2 cannot parse an unclosed group.
SELECT count() FROM numbers(10) WHERE match(toString(number), '('); -- { serverError CANNOT_COMPILE_REGEXP }

-- RE2 parses a million alternatives, but simplifying them exhausts the budget of its walker,
-- and compiling them exceeds its memory limit.
SELECT count() FROM numbers(10) WHERE match(toString(number), repeat('x|', 1000000) || 'x'); -- { serverError CANNOT_COMPILE_REGEXP }
