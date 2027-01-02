-- Tags: no-tsan, no-msan
-- no-tsan, no-msan: it takes too long to parse the long chains.

-- `.*` and `.COLUMNS(...)` keep the expression before them, so a chain of them is a deep AST.
SELECT formatQuery(concat('SELECT x', repeat('.*', 1500))) FORMAT Null; -- { serverError TOO_DEEP_AST }
SELECT formatQuery(concat('SELECT x', repeat('.COLUMNS(a)', 1500))) FORMAT Null; -- { serverError TOO_DEEP_AST }
SELECT formatQuery(concat('SELECT x', repeat('.COLUMNS(\'a\')', 1500))) FORMAT Null; -- { serverError TOO_DEEP_AST }
SELECT formatQuerySingleLine('SELECT x.*.*.COLUMNS(a).COLUMNS(\'a\')');

-- The AST below is processed before its depth is checked, or without a limit.
SET max_query_size = 0;
-- The parser copies the keys.
SELECT formatQuery(concat('FROM t |> AGGREGATE count() GROUP BY x', repeat('.*', 130000))) FORMAT Null; -- { serverError TOO_DEEP_RECURSION }
SELECT formatQuery(concat('FROM t |> AGGREGATE count() GROUP BY x', repeat('.COLUMNS(a)', 130000))) FORMAT Null; -- { serverError TOO_DEEP_RECURSION }
SELECT formatQuery(concat('FROM t |> AGGREGATE count() GROUP BY x', repeat('.COLUMNS(\'a\')', 130000))) FORMAT Null; -- { serverError TOO_DEEP_RECURSION }
SELECT formatQuery(concat('SELECT x', repeat('.*', 130000))) SETTINGS max_parser_depth = 0 FORMAT Null; -- { serverError TOO_DEEP_RECURSION }
-- There is no limit for an expression in `VALUES`. A subquery in it needs the name of its column.
SELECT * FROM format(Values, 'x UInt8', concat('(x', repeat('.*', 130000), ')')); -- { serverError TOO_DEEP_RECURSION }
SELECT * FROM format(Values, 'x String', concat('((SELECT toString(x', repeat('.*', 300000), ')))')); -- { serverError TOO_DEEP_RECURSION }
SELECT * FROM format(Values, 'x String', concat('((SELECT toString(x', repeat('.COLUMNS(a)', 200000), ')))')); -- { serverError TOO_DEEP_RECURSION }
SELECT * FROM format(Values, 'x String', concat('((SELECT toString(x', repeat('.COLUMNS(\'a\')', 200000), ')))')); -- { serverError TOO_DEEP_RECURSION }
-- The parser discards the chain.
SELECT * FROM format(Values, 'x UInt8', concat('((SELECT sum(1) OVER (PARTITION BY x', repeat('.*', 130000), ' 1)))')); -- { serverError SYNTAX_ERROR }
