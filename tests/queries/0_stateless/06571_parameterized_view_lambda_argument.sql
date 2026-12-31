-- The analyzer does not fold a constant expression with a lambda, so it has to be evaluated to be passed to a parameterized view.

DROP VIEW IF EXISTS v_array_parameter;
DROP VIEW IF EXISTS v_uint_parameter;
DROP VIEW IF EXISTS v_nullable_parameter;
CREATE VIEW v_array_parameter AS SELECT {codes:Array(UInt8)} AS codes;
CREATE VIEW v_uint_parameter AS SELECT {total:UInt64} AS total;
CREATE VIEW v_nullable_parameter AS SELECT {total:Nullable(UInt64)} AS total;

SELECT 'lambda';
SELECT * FROM v_array_parameter(codes = arrayFilter(x -> x >= 2, [1, 2, 3]));
SELECT * FROM v_array_parameter(codes = CAST(arrayFilter(x -> x >= 2, [1, 2, 3]), 'Array(UInt8)'));
SELECT * FROM v_uint_parameter(total = arraySum(x -> x * 2, [1, 2, 3]));
SELECT * FROM v_nullable_parameter(total = arraySum(x -> x * 2, [1, 2, 3]));

SELECT 'nested lambda';
SELECT * FROM v_array_parameter(codes = arrayMap(x -> arrayCount(y -> y <= x, [1, 2, 3]), [1, 2]));

SELECT 'aliases';
WITH arrayFilter(x -> x >= 2, [1, 2, 3]) AS filtered SELECT * FROM v_array_parameter(codes = filtered);
WITH 2 AS threshold SELECT * FROM v_array_parameter(codes = arrayFilter(x -> x >= threshold, [1, 2, 3]));

SELECT 'constant too large for folding';
-- Constants above 1 MiB are not folded.
SELECT length(codes) FROM v_array_parameter(codes = arrayWithConstant(200000, toUInt64(1)));

SELECT 'not constant';
SELECT * FROM v_uint_parameter(total = rand()); -- { serverError BAD_ARGUMENTS }
SELECT * FROM v_array_parameter(codes = arrayMap(x -> rand() % 10, [1, 2])); -- { serverError BAD_ARGUMENTS }
SELECT * FROM v_nullable_parameter(total = rand()); -- { serverError BAD_ARGUMENTS }
SELECT * FROM numbers(3) AS t, v_uint_parameter(total = t.number); -- { serverError BAD_ARGUMENTS }
SELECT * FROM numbers(3) AS t, v_nullable_parameter(total = t.number); -- { serverError BAD_ARGUMENTS }
SELECT (SELECT total FROM v_nullable_parameter(total = number)) FROM numbers(3); -- { serverError BAD_ARGUMENTS }
SELECT * FROM numbers(3) AS t, v_uint_parameter(total = t.number + 1); -- { serverError BAD_ARGUMENTS }
SELECT * FROM numbers(3) AS t, v_array_parameter(codes = arrayFilter(x -> x > t.number, [1, 2, 3])); -- { serverError BAD_ARGUMENTS }

-- The column must not be taken for the function `user`, which can be called without parentheses.
SELECT * FROM values('user String', 'a', 'bbb'), v_uint_parameter(total = length(user)); -- { serverError BAD_ARGUMENTS }
SELECT * FROM values('user String', 'a', 'bbb'), v_uint_parameter(total = arraySum(x -> x + length(user), [1, 2])); -- { serverError BAD_ARGUMENTS }

SELECT 'subquery inside a lambda';
SELECT * FROM v_uint_parameter(total = arraySum(x -> x + assumeNotNull((SELECT max(number) FROM numbers(3))), [1, 2]));

DROP VIEW v_nullable_parameter;
DROP VIEW v_uint_parameter;
DROP VIEW v_array_parameter;
