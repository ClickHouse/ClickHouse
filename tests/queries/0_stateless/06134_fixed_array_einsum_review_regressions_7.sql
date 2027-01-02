SET allow_experimental_fixed_array_type = 1;

-- A name in a subquery can be a column of the subquery, so an index of `einsum` cannot be used there.
SELECT einsum(i -> a[i] + (SELECT a[i] FROM values('a Array(UInt8), i UInt8, x1 UInt8', ([10, 20], 1, 100)))) FROM (SELECT [1, 2] AS a); -- { serverError BAD_ARGUMENTS }
SELECT arrayMap(i -> a[i] + (SELECT a[i] FROM values('a Array(UInt8), i UInt8, x1 UInt8', ([10, 20], 1, 100))), [1, 2]) FROM (SELECT [1, 2] AS a);
SELECT einsum(i -> a[i] * a[i] + length((SELECT [1]))) FROM (SELECT [1, 2] AS a);

-- The generated call of `arrayMap` must not be bound to another function.
WITH (f, a) -> [7, 8] AS arrayMap SELECT einsum(i -> m[i][1]) FROM (SELECT [[1, 9], [2, 8]] AS m); -- { serverError BAD_ARGUMENTS }
SELECT einsum(i -> m[i][1]) FROM (SELECT [[1, 9], [2, 8]] AS m);

-- The name of a called function is not a use of an index with the same name.
WITH x -> plus(x, 1) AS f SELECT einsum(plus -> a[plus] + f(0)) FROM (SELECT [1, 2] AS a);
WITH x -> a[plus] AS f SELECT einsum(plus -> a[plus] + f(0)) FROM (SELECT [1, 2] AS a); -- { serverError BAD_ARGUMENTS }

-- A tuple in a `FixedArray` of NULLs, like in an `Array` of NULLs.
SELECT (toUInt8(1), toUInt8(2)) IN CAST([NULL, NULL], 'FixedArray(2, Nullable(UInt8))');
SELECT (toUInt8(1), toUInt8(2)) IN CAST([NULL, NULL], 'Array(Nullable(UInt8))');

-- An empty axis makes the contraction empty, regardless of its position.
SELECT einsum('a,b,c,d->', range(16384), range(16384), range(16384), emptyArrayUInt64());
SELECT einsum('a,b,c,d->', emptyArrayUInt64(), range(16384), range(16384), range(16384));

-- The default of the elements is the default of their type.
SELECT emptyArrayToSingle(materialize(CAST([], 'Array(FixedArray(2, Enum8(''a'' = 1)))')));
SELECT emptyArrayToSingle(materialize(CAST([], 'Array(FixedArray(2, UInt8))')));

-- The elements are converted from their own type: a `Date` is the number of days.
DROP TABLE IF EXISTS t_fixed_array_date_elements;
CREATE TABLE t_fixed_array_date_elements (x FixedArray(1, DateTime('UTC')), y Array(DateTime('UTC'))) ENGINE = Memory;
INSERT INTO t_fixed_array_date_elements VALUES ([toDate('1970-01-02')], [toDate('1970-01-02')]);
SELECT * FROM t_fixed_array_date_elements;
DROP TABLE t_fixed_array_date_elements;

-- An array of tuples of a key and a value with another size of the array is not a member of a set of maps.
SELECT [('a', [1])] IN (SELECT CAST(map('a', [1, 2]), 'Map(String, FixedArray(2, UInt8))'));
SELECT [('a', [1, 2])] IN (SELECT CAST(map('a', [1, 2]), 'Map(String, FixedArray(2, UInt8))'));

-- Subscripts in the operand of `.*` and `.COLUMNS`.
SELECT formatQuery('SELECT ([[1, 2]][1, 1]).*, ([[(1, 2)]][][1]).COLUMNS(\'a\')');

-- An explicit call of `arrayElement` does not continue the chain of subscripts.
SELECT arrayElement([[1, 2], [3, 4]][], 1), [[1, 2], [3, 4]][][1];

-- A deep expression in a list of subscripts is checked at its own depth, like in the chain of subscripts.
-- The depth leaves room for the debug build check, which parses the formatted query `((((a[1])[1])[1])[1])[...]` again.
SELECT [[[[[1, 2]]]]][1][1][1][1][abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(1))))))))))] SETTINGS max_parser_depth = 34;
SELECT [[[[[1, 2]]]]][1, 1, 1, 1, abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(1))))))))))] SETTINGS max_parser_depth = 34;

-- A column named `array` is quoted to be subscripted, unquoted `array[...]` is the array constructor.
SELECT `array`[1, 2], `array`[], array[1, 2] FROM (SELECT [[1, 2], [3, 4]] AS `array`);
