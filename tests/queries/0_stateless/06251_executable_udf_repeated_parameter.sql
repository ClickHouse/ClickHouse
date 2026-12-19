-- A parameter of an executable user defined function that is repeated in `command` after another parameter
-- is the same parameter: `test_function_with_repeated_parameter` (configured in `tests/config/test_function.xml`
-- with `{p:UInt64} {q:UInt64} {p:UInt64}`) takes two parameters, not three.
-- The function is called on zero rows, so its script is not started.
-- https://github.com/ClickHouse/ClickHouse/issues/141893

SELECT test_function_with_repeated_parameter(1, 2)(number) FROM numbers(0);
SELECT test_function_with_repeated_parameter(1, 2, 3)(number) FROM numbers(0); -- { serverError BAD_ARGUMENTS }
SELECT test_function_with_repeated_parameter(1)(number) FROM numbers(0); -- { serverError BAD_ARGUMENTS }
