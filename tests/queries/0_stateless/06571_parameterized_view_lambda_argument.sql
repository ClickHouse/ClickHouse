-- A constant expression with a lambda is not folded by the analyzer, so such an argument of a parameterized view was
-- ignored and the query failed with `UNKNOWN_QUERY_PARAMETER`.

DROP VIEW IF EXISTS v_array_parameter;
DROP VIEW IF EXISTS v_uint_parameter;
DROP VIEW IF EXISTS v_nullable_parameter;
CREATE VIEW v_array_parameter AS SELECT {a:Array(UInt8)} AS a;
CREATE VIEW v_uint_parameter AS SELECT {x:UInt64} AS x;
CREATE VIEW v_nullable_parameter AS SELECT {n:Nullable(UInt64)} AS n;

SELECT 'lambda';
SELECT * FROM v_array_parameter(a = arrayFilter(x -> x >= 2, [1, 2, 3]));
SELECT * FROM v_array_parameter(a = CAST(arrayFilter(x -> x >= 2, [1, 2, 3]), 'Array(UInt8)'));
SELECT * FROM v_uint_parameter(x = arraySum(x -> x * 2, [1, 2, 3]));
SELECT * FROM v_nullable_parameter(n = arraySum(x -> x * 2, [1, 2, 3]));

SELECT 'nested lambda';
SELECT * FROM v_array_parameter(a = arrayMap(x -> arrayCount(y -> y <= x, [1, 2, 3]), [1, 2]));

SELECT 'aliases';
WITH arrayFilter(x -> x >= 2, [1, 2, 3]) AS filtered SELECT * FROM v_array_parameter(a = filtered);
WITH 2 AS threshold SELECT * FROM v_array_parameter(a = arrayFilter(x -> x >= threshold, [1, 2, 3]));

SELECT 'constant too large for folding';
SELECT length(a) FROM v_array_parameter(a = arrayWithConstant(200000, toUInt64(1)));

SELECT 'not constant';
SELECT * FROM v_uint_parameter(x = rand()); -- { serverError BAD_ARGUMENTS }
SELECT * FROM v_array_parameter(a = arrayMap(x -> rand() % 10, [1, 2])); -- { serverError BAD_ARGUMENTS }
SELECT * FROM v_nullable_parameter(n = rand()); -- { serverError BAD_ARGUMENTS }
SELECT * FROM numbers(3) AS t, v_uint_parameter(x = t.number); -- { serverError BAD_ARGUMENTS }
SELECT * FROM numbers(3) AS t, v_nullable_parameter(n = t.number); -- { serverError BAD_ARGUMENTS }
SELECT (SELECT n FROM v_nullable_parameter(n = number)) FROM numbers(3); -- { serverError BAD_ARGUMENTS }
SELECT * FROM numbers(3) AS t, v_uint_parameter(x = t.number + 1); -- { serverError BAD_ARGUMENTS }
SELECT * FROM numbers(3) AS t, v_array_parameter(a = arrayFilter(x -> x > t.number, [1, 2, 3])); -- { serverError BAD_ARGUMENTS }

-- The column must not be taken for the function `user`, which can be called without parentheses.
SELECT * FROM values('user String', 'a', 'bbb'), v_uint_parameter(x = length(user)); -- { serverError BAD_ARGUMENTS }
SELECT * FROM values('user String', 'a', 'bbb'), v_uint_parameter(x = arraySum(x -> x + length(user), [1, 2])); -- { serverError BAD_ARGUMENTS }

SELECT 'subquery inside a lambda';
SELECT * FROM v_uint_parameter(x = arraySum(x -> x + assumeNotNull((SELECT max(number) FROM numbers(3))), [1, 2]));

DROP VIEW v_nullable_parameter;
DROP VIEW v_uint_parameter;
DROP VIEW v_array_parameter;
