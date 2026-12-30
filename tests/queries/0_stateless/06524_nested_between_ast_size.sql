-- The subject of `BETWEEN` is in the AST twice, so every nested or chained `BETWEEN` doubles it.
SELECT length(formatQuery('SELECT ' || repeat('(', 20) || '1' || repeat(' BETWEEN 0 AND 1)', 20))); -- { serverError TOO_SLOW_PARSING }
SELECT length(formatQuery('SELECT x' || repeat(' NOT BETWEEN 2 + 1 AND 4 - y', 20))); -- { serverError TOO_SLOW_PARSING }
-- The limit is for the whole query: one chain of 12 is accepted, 40 are not.
SELECT length(formatQuerySingleLine('SELECT ' || repeat('(', 12) || '1' || repeat(' BETWEEN 0 AND 1)', 12)));
SELECT length(formatQuery('SELECT 1' || repeat(', ' || repeat('(', 12) || '1' || repeat(' BETWEEN 0 AND 1)', 12), 40))); -- { serverError TOO_SLOW_PARSING }

SELECT (((1 BETWEEN 0 AND 1) BETWEEN 0 AND 1) BETWEEN 2 AND 3), 5 NOT BETWEEN 1 AND 4 BETWEEN 1 AND 1;
