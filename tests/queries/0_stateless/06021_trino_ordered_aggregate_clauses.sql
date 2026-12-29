-- Ordered aggregates of the Trino dialect: `array_agg(x ORDER BY k)` and
-- `listagg(x, sep) WITHIN GROUP (ORDER BY k)`, with the trailing `FILTER (WHERE ...)`
-- and `OVER ...` clauses that attach to the rewritten call.
-- Behaviour source: the contract comment of `translateOrderedAggregate` in
-- src/Parsers/Trino/TrinoSyntaxTranslator.cpp (ClickHouse has no ordered aggregates,
-- so these forms are rewritten through arraySort over (value, key) tuples) and the
-- Trino reference pages for array_agg, listagg and the aggregate FILTER/OVER clauses.
-- A form the rewrite cannot express is refused with NOT_IMPLEMENTED and a source
-- position instead of being silently mistranslated. The translation runs in the
-- parser, so the client raises these errors and every annotation is a clientError.

SET enable_trino_dialect = 1;
SET dialect = 'trino';

SELECT '-- FILTER selects the rows, the aggregate ORDER BY sorts what is left';
SELECT array_agg(x ORDER BY x) FILTER (WHERE x > 1) FROM (VALUES 3, 1, 2) AS t(x);

SELECT '-- OVER: the ordering applies inside the window partition, not row by row';
SELECT g, array_agg(x ORDER BY x) OVER (PARTITION BY g)
FROM (VALUES (1, 3), (1, 1), (2, 2)) AS t(g, x) ORDER BY g, x;
SELECT g, array_agg(x ORDER BY x) OVER w
FROM (VALUES (1, 3), (1, 1), (2, 2)) AS t(g, x) WINDOW w AS (PARTITION BY g) ORDER BY g, x;

-- Legal Trino spellings the rewrite cannot express: DISTINCT would have to be applied
-- before the sort of the collected tuples, the rewrite carries exactly one sort key
-- next to the value, and ON OVERFLOW has no counterpart in arrayStringConcat.
-- A comment may not sit directly above an annotated statement: for an error raised by the
-- parser the client looks for the annotation on the line the statement text starts on.
SELECT '-- legal Trino forms the rewrite cannot express';
SELECT array_agg(DISTINCT x ORDER BY x) FROM (VALUES 1) AS t(x); -- { clientError NOT_IMPLEMENTED }
SELECT array_agg(x ORDER BY y, x) FROM (VALUES (1, 2)) AS t(x, y); -- { clientError NOT_IMPLEMENTED }
SELECT listagg(x, ',' ON OVERFLOW ERROR) WITHIN GROUP (ORDER BY x) FROM (VALUES 'a') t(x); -- { clientError NOT_IMPLEMENTED }

-- Malformed ordered aggregates are refused rather than translated. The last two statements
-- leave a parenthesis open and have to stay last: the translator reads one statement up to
-- the first top-level semicolon, which an unclosed parenthesis moves out of the top level.
SELECT '-- malformed ordered aggregates are refused';
SELECT listagg(x ORDER BY x) WITHIN GROUP (ORDER BY x) FROM (VALUES 'a') AS t(x); -- { clientError NOT_IMPLEMENTED }
SELECT array_agg(x ORDER BY DESC) FROM (VALUES 1) AS t(x); -- { clientError NOT_IMPLEMENTED }
SELECT array_agg(x, y ORDER BY x) FROM (VALUES (1, 2)) AS t(x, y); -- { clientError NOT_IMPLEMENTED }
SELECT array_agg(x ORDER BY x) OVER 1 FROM (VALUES 1) AS t(x); -- { clientError NOT_IMPLEMENTED }
SELECT array_agg(x ORDER BY x) FILTER (WHERE x > 1 FROM (VALUES 1) AS t(x); -- { clientError NOT_IMPLEMENTED }
SELECT array_agg(x ORDER BY x FROM (VALUES 1) AS t(x); -- { clientError SYNTAX_ERROR }
