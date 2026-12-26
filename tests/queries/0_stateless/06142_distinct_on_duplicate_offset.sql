-- `DISTINCT ON` is parsed as `LIMIT 1 BY`, which opens a second `LIMIT` slot after it. That slot checked for
-- a length, but not for the offset of a standalone `OFFSET` before it, and the second offset replaced the first
-- without an error: `DISTINCT ON (x) ... OFFSET 1 LIMIT 2 OFFSET 3` read as `LIMIT 3, 2`.
-- https://github.com/ClickHouse/ClickHouse/issues/139954

--- Controls: one offset per query is accepted in every form.
SELECT groupArray(number) FROM (SELECT DISTINCT ON (number) number FROM numbers(6) ORDER BY number OFFSET 1);
SELECT groupArray(number) FROM (SELECT DISTINCT ON (number) number FROM numbers(6) ORDER BY number OFFSET 1 LIMIT 2);
SELECT groupArray(number) FROM (SELECT DISTINCT ON (number) number FROM numbers(6) ORDER BY number LIMIT 2 OFFSET 3);
SELECT groupArray(number) FROM (SELECT DISTINCT ON (number) number FROM numbers(6) ORDER BY number LIMIT 3, 2);
SELECT groupArray(number) FROM (SELECT number FROM numbers(6) ORDER BY number LIMIT 1 OFFSET 0 BY number LIMIT 2 OFFSET 3);
SELECT groupArray(number) FROM (SELECT number FROM numbers(6) ORDER BY number LIMIT 1 BY number OFFSET 2);

--- A second query-level offset is a syntax error.
SELECT formatQuerySingleLine('SELECT DISTINCT ON (number) number FROM numbers(6) ORDER BY number OFFSET 1 LIMIT 2 OFFSET 3'); -- { serverError SYNTAX_ERROR }
SELECT formatQuerySingleLine('SELECT DISTINCT ON (number) number FROM numbers(6) ORDER BY number OFFSET 1 LIMIT 3, 2'); -- { serverError SYNTAX_ERROR }
SELECT formatQuerySingleLine('SELECT number FROM numbers(6) ORDER BY number LIMIT 1 BY number OFFSET 1 LIMIT 2 OFFSET 3'); -- { serverError SYNTAX_ERROR }
