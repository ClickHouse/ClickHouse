-- The column-backed state of `groupArraySorted` (for `Dynamic`, `JSON` and types with `UUID2`) orders the values like
-- the comparison of fields: `NULL` is the smallest value also inside a `Tuple`, an `Array` or a `Map`,
-- and `NaN` is greater than any other number.

SELECT groupArraySorted(1)(CAST(tuple(x) AS Dynamic)) FROM (SELECT arrayJoin([toNullable(1), NULL]) AS x);
SELECT groupArraySorted(1)(CAST([x] AS Dynamic)) FROM (SELECT arrayJoin([toNullable(1), NULL]) AS x);
SELECT groupArraySorted(2)(CAST(map('a', x) AS Dynamic)) FROM (SELECT arrayJoin([toNullable(1), NULL, 3]) AS x);
SELECT groupArraySorted(2)(CAST(tuple(x) AS Dynamic)) FROM (SELECT arrayJoin([toNullable(1), nan, NULL]) AS x);
SELECT groupArraySorted(2)(CAST(x AS Dynamic)) FROM (SELECT arrayJoin([1, nan, 2]) AS x);
SELECT groupArraySorted(2)(CAST([x] AS Dynamic)) FROM (SELECT arrayJoin([[1], [nan], [1, 2]]) AS x);

-- Through the threshold of the state and the merge of the states.
SELECT groupArraySorted(3)(CAST(tuple(if(number % 7 = 0, NULL, toNullable(number))) AS Dynamic)) FROM numbers(1000) SETTINGS max_block_size = 10;
SELECT groupArraySorted(3)(CAST([if(number % 7 = 3, NULL, toNullable(number))] AS Dynamic)) FROM numbers(1000) SETTINGS max_block_size = 10, max_threads = 4;

-- A tuple with a `UUID2` value sorts in the order of `UUID2`.
SELECT groupArraySorted(3)(tuple(u, x)) FROM (SELECT toUUID2(concat('0000000', toString(number % 3), '-0000-0000-0000-00000000000', toString(2 - number % 3))) AS u, if(number = 0, NULL, toNullable(number)) AS x FROM numbers(6));
