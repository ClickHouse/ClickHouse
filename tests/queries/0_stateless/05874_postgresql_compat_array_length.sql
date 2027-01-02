-- `array_length(arr, dimension)` of PostgreSQL: the length of the array, and `NULL` for an empty array
-- and for a dimension the array does not have.
SELECT array_length([1, 2, 3], 1), ARRAY_LENGTH(['a'], 1), array_length([[1, 2], [3, 4]], 1);
SELECT array_length([], 1), array_length(emptyArrayString(), 1);
SELECT array_length([1, 2, 3], 2), array_length([1, 2, 3], 0), array_length([1, 2, 3], -1), array_length([[1, 2], [3, 4]], 3);
SELECT array_length(arr, 1) FROM (SELECT arrayJoin([[1, 2], [], [3]]) AS arr);
SELECT array_length([1, 2], NULL), array_length([1, 2], toNullable(1)), toTypeName(array_length([1], 1));

-- The nested arrays can have different sizes, so another dimension of a nested array has no single length.
SELECT array_length([[1, 2], [3, 4]], 2); -- { serverError NOT_IMPLEMENTED }
SELECT array_length('a', 1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT array_length([1]); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

-- A `NULL` of the dimension is not looked at: `nullIf` keeps the value 2 under it, which would be refused.
SELECT number, array_length([[1]], nullIf(number + 1, 2)) FROM numbers(2) ORDER BY number;
SELECT number, array_length([[1]], if(number = 0, 1, NULL)), array_length(materialize([[1]]), nullIf(materialize(2), 2)) FROM numbers(2) ORDER BY number;

-- The result is `Int32`. An array of empty tuples can have more elements than that, and its length is not wrapped.
WITH arrayWithConstant(1000000000, tuple()) AS a SELECT array_length(arrayConcat(a, a, arrayWithConstant(147483647, tuple())), 1);
WITH arrayWithConstant(1000000000, tuple()) AS a SELECT array_length(arrayConcat(a, a, arrayWithConstant(147483648, tuple())), 1); -- { serverError TOO_LARGE_ARRAY_SIZE }
WITH arrayWithConstant(1000000000, tuple()) AS a SELECT array_length(arrayConcat(a, a, arrayWithConstant(147483648, tuple())), 2);
