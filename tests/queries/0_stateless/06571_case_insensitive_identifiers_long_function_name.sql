-- The suffixes of combinators are stripped from a function name recursively, so the length of the name is checked first.
SET enable_eval_table_function = 1;

SELECT * FROM eval(concat('SELECT x', repeat('If', 60000), '(0)(1, 1) SETTINGS enable_case_insensitive_syntax = 1')); -- { serverError TOO_LARGE_STRING_SIZE }

-- An unused expression is not resolved, so its name is not checked.
SELECT * FROM eval(concat('WITH x', repeat('If', 60000), '(0)(1, 1) AS unused SELECT 1 SETTINGS enable_case_insensitive_syntax = 1'));
