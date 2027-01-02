-- The subject of `BETWEEN` is shared by its two comparisons, so nested `BETWEEN` is a DAG with exponentially many paths.
-- The Trino function mapping must rewrite each node once instead of copying it once per path,
-- so the query is rejected by `max_ast_elements` without exponential memory.

SET enable_trino_dialect = 1;
SET dialect = 'trino';
SET max_memory_usage = 100000000;

SELECT ((((((((((((((((1 BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2); -- { serverError TOO_BIG_AST }
SELECT ((((((((((((((((length('abc') BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2); -- { serverError TOO_BIG_AST }
SELECT ((((((((((((((((count(*) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) FROM numbers(3); -- { serverError TOO_BIG_AST }

-- A mapped function around the shared subject: its list of arguments is modified in place, not copied.
SELECT if(((((((((((((((((1 BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2), 1, 0); -- { serverError TOO_BIG_AST }
SELECT regexp_replace(toString(((((((((((((((((1 BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2) BETWEEN 0 AND 2)), 'a', '$1'); -- { serverError TOO_BIG_AST }

-- The rewrites of a shared subject are applied once.
SELECT (length('abc') BETWEEN 0 AND 5) BETWEEN 1 AND 1;
SELECT count(*) BETWEEN 3 AND 3, toTypeName(count(*)) FROM numbers(3);
SELECT sum(number) BETWEEN 3 AND 3 FROM numbers(3);
SELECT sum(number) BETWEEN 3 AND 3 FROM numbers(0);
