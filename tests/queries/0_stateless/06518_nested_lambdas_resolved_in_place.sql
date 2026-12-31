-- Nested lambdas are resolved without copies, and names are looked up only in the scopes that can have them.

SELECT 'The same lambda in several places';
WITH x -> x + number AS f SELECT arrayMap(f, [1, 2]), arrayMap(f, ['1'::UInt64 + 1]), arrayMap(y -> arraySum(arrayMap(f, [y, y])), [10]), f(5) FROM numbers(2);
WITH x -> arrayMap(y -> (x, y), [1, 2]) AS f SELECT arrayMap(f, ['a', 'b']), arrayMap(f, [1.5]);
WITH arrayMap(x -> x * 2, [number, 1]) AS a SELECT a, arrayMap(x -> x + a[1], a), a FROM numbers(1, 2);

SELECT 'Arguments with the same names';
SELECT arrayMap(x -> arrayMap(x -> x * 10, [x, x + 1]), [1, 2]);
SELECT arrayMap(x -> arrayMap(y -> arrayMap(x -> x + y, [y, 100]), [x, x + 1]), [1, 2]);
SELECT number + 1 AS n, arrayMap(number -> arrayMap(z -> (z, number, n), [7]), [10, 20]) FROM numbers(2);
WITH t LIKE '%_1%' AS issue SELECT arrayMap(u -> arrayFilter(t -> NOT issue, ['a_1', 'b_2', u]), ['c_1', 'd']);
WITH number * 2 AS a, a + 1 AS b SELECT arrayMap(a -> arrayMap(b1 -> arrayMap(number -> (a, b1, number, b), [3]), [2]), [1]) FROM numbers(3);
SELECT arrayMap(x -> arrayMap(y -> x.1 + y.2, [(x.2, 5)]), [(1, 2)::Tuple(a Int32, b Int32)]);
SELECT arrayMap(x -> arrayMap(y -> x.b + y, [x.a]), [(1, 2)::Tuple(a Int32, b Int32)]);

SELECT 'Columns, aliases and subqueries inside';
SELECT arrayMap(x -> arrayMap(y -> x + y + t.number + (y * 2 AS d) + d, [1]), [number]) FROM numbers(2) AS t;
SELECT arrayMap(x -> arrayFilter(y -> y IN (SELECT number FROM numbers(2)), [x, 1, 5]), [0, 3]);
SELECT arrayMap(x -> arrayMap(y -> y + (SELECT max(number) FROM numbers(10)), [x]), [1, 2]);
SELECT k, arrayMap(x -> arrayMap(y -> y + k + sum(number), [x]), [1]) FROM numbers(4) GROUP BY number % 2 AS k ORDER BY k;
SELECT a, arrayMap(x -> arrayMap(y -> y + a, [x]), [1]) FROM numbers(2) ARRAY JOIN [number, 5] AS a ORDER BY a, number;
SELECT groupArray(arrayMap(x -> arrayMap(y -> y + number, [x]), [1])) FROM numbers(3);
SELECT number % 2 AS k, arrayMap(x -> arrayMap(y -> (y, k), [x]), [1]) AS r FROM numbers(3) GROUP BY ROLLUP(k) ORDER BY k NULLS LAST SETTINGS group_by_use_nulls = 1;

SELECT 'Functions that are different for each row are not constant in nested lambdas';
SELECT uniq(arrayMap(x -> arrayMap(y -> rand64(y), [x]), [1])) > 1 FROM numbers(100);
SELECT count() > 0 AND count() < 1000 FROM numbers(1000) WHERE arrayExists(x -> arrayExists(y -> rand(y) % 2 = 0, [x]), [1]);
SELECT uniq(arrayMap(x -> arrayMap(y -> now64(9), [x]), [1])) FROM numbers(100);

SELECT 'Recursion and limits';
WITH x -> g(x) AS f, x -> arrayMap(y -> f(y), [x]) AS g SELECT f(1); -- { serverError UNSUPPORTED_METHOD }
WITH arrayMap(x -> a, [1]) AS a SELECT a; -- { serverError CYCLIC_ALIASES, UNKNOWN_IDENTIFIER }
SELECT arrayMap(x -> arrayMap(y -> unknown_name, [x]), [1]); -- { serverError UNKNOWN_IDENTIFIER }
SELECT arrayMap(x -> arrayMap(y -> y + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1, [x]), [1]) SETTINGS max_expanded_ast_elements = 15; -- { serverError BAD_ARGUMENTS }

SELECT 'Deep nesting';
WITH number * 0 AS c0, number * 1 AS c1, number * 2 AS c2, number * 3 AS c3, number * 4 AS c4, number * 5 AS c5, number * 6 AS c6
SELECT arrayMap(x1 -> arrayMap(x2 -> arrayMap(x3 -> arrayMap(x4 -> arrayMap(x5 -> arrayMap(x6 -> arrayMap(x7 -> arrayMap(x8 -> arrayMap(x9 -> arrayMap(x10 -> arrayMap(x11 -> arrayMap(x12 -> arrayMap(x13 -> arrayMap(x14 -> arrayMap(x15 -> arrayMap(x16 -> arrayMap(x17 -> arrayMap(x18 -> arrayMap(x19 -> arrayMap(x20 -> arrayMap(x21 -> arrayMap(x22 -> arrayMap(x23 -> arrayMap(x24 -> arrayMap(x25 -> arrayMap(x26 -> arrayMap(x27 -> arrayMap(x28 -> arrayMap(x29 -> arrayMap(x30 -> arrayMap(x31 -> arrayMap(x32 -> arrayMap(x33 -> arrayMap(x34 -> arrayMap(x35 -> arrayMap(x36 -> arrayMap(x37 -> arrayMap(x38 -> arrayMap(x39 -> arrayMap(x40 -> arrayMap(x41 -> arrayMap(x42 -> arrayMap(x43 -> arrayMap(x44 -> arrayMap(x45 -> arrayMap(x46 -> arrayMap(x47 -> arrayMap(x48 -> arrayMap(x49 -> arrayMap(x50 -> arrayMap(x51 -> arrayMap(x52 -> arrayMap(x53 -> arrayMap(x54 -> arrayMap(x55 -> arrayMap(x56 -> arrayMap(x57 -> arrayMap(x58 -> arrayMap(x59 -> arrayMap(x60 -> x60 + 1, [x59 + c4])[1], [x58 + c3])[1], [x57 + c2])[1], [x56 + c1])[1], [x55 + c0])[1], [x54 + c6])[1], [x53 + c5])[1], [x52 + c4])[1], [x51 + c3])[1], [x50 + c2])[1], [x49 + c1])[1], [x48 + c0])[1], [x47 + c6])[1], [x46 + c5])[1], [x45 + c4])[1], [x44 + c3])[1], [x43 + c2])[1], [x42 + c1])[1], [x41 + c0])[1], [x40 + c6])[1], [x39 + c5])[1], [x38 + c4])[1], [x37 + c3])[1], [x36 + c2])[1], [x35 + c1])[1], [x34 + c0])[1], [x33 + c6])[1], [x32 + c5])[1], [x31 + c4])[1], [x30 + c3])[1], [x29 + c2])[1], [x28 + c1])[1], [x27 + c0])[1], [x26 + c6])[1], [x25 + c5])[1], [x24 + c4])[1], [x23 + c3])[1], [x22 + c2])[1], [x21 + c1])[1], [x20 + c0])[1], [x19 + c6])[1], [x18 + c5])[1], [x17 + c4])[1], [x16 + c3])[1], [x15 + c2])[1], [x14 + c1])[1], [x13 + c0])[1], [x12 + c6])[1], [x11 + c5])[1], [x10 + c4])[1], [x9 + c3])[1], [x8 + c2])[1], [x7 + c1])[1], [x6 + c0])[1], [x5 + c6])[1], [x4 + c5])[1], [x3 + c4])[1], [x2 + c3])[1], [x1 + c2])[1], [number + c1])[1] FROM numbers(3);
