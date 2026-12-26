-- `least` and `greatest` of one non-constant argument and constant ones: the first of equal best arguments wins.

SELECT least(toString(number), '3', '1'), greatest(toString(number), '3', '1'), least('2', toString(number)), greatest('2', toString(number), '2') FROM numbers(4);
SELECT greatest([0.], [-0.], [toFloat64(number) - 1]), least([-0.], [toFloat64(number)], [0.]) FROM numbers(3);
SELECT greatest([nan], [toFloat64(number)], [1.]), least([nan], [toFloat64(number)], [1.]) FROM numbers(3);
SELECT least(tuple(number % 3, 'x'), tuple(1, 'y'), tuple(1, 'x')), greatest(tuple(1, 'y'), tuple(number % 3, 'z')) FROM numbers(3);
SELECT least(if(number % 2 = 0, NULL, toString(number)), '1'), greatest(if(number % 2 = 0, NULL, toString(number)), '1') FROM numbers(4);
SELECT least(toLowCardinality(toString(number)), 'a', '2'), toTypeName(least(toLowCardinality(toString(number)), 'a')) FROM numbers(3);
SELECT sum(cityHash64(least(toString(number), 'b', 'a', 'c'))), sum(cityHash64(greatest(toString(number), 'b', '5', 'c'))) FROM numbers(10000);

-- Arrays are copied without temporary columns, so these fit in the memory limit.
SELECT sum(length(greatest(arrayWithConstant(number % 2, toUInt8(0)), arrayWithConstant(64, toUInt8(1))))) FROM numbers(65536) SETTINGS max_threads = 1, max_block_size = 65536, max_memory_usage = 16777216;
SELECT sum(length(greatest(arrayWithConstant(number % 2, toNullable(toUInt8(0))), arrayWithConstant(64, toNullable(toUInt8(1)))))) FROM numbers(65536) SETTINGS max_threads = 1, max_block_size = 65536, max_memory_usage = 25165824;

-- Arrays of `Nullable` values with NULL elements, selected from both arguments.
SELECT number, greatest(arrayWithConstant(number % 3, if(number % 2 = 1, NULL, toNullable(toUInt8(number)))), [toNullable(toUInt8(2)), NULL]), least(arrayWithConstant(number % 3, if(number % 2 = 1, NULL, toNullable(toUInt8(number)))), [toNullable(toUInt8(2)), NULL]) FROM numbers(8);
SELECT number, greatest([toNullable(toUInt8(1)), if(number % 2 = 1, NULL, toNullable(toUInt8(number)))], [toNullable(toUInt8(1))]), least([toNullable(toUInt8(1)), if(number % 2 = 1, NULL, toNullable(toUInt8(number)))], [toNullable(toUInt8(1))]) FROM numbers(4);

-- The column wins in every row, against short constants and against long ones that are not folded.
SELECT least(toString(number), 'z', 'y'), greatest(toString(number), '', '0') FROM numbers(3);
SELECT sum(cityHash64(least(toString(number), 'z', 'y'))) FROM numbers(10000);
WITH arrayConcat(arrayWithConstant(1000, 'z'), ['z2']) AS c2, arrayConcat(arrayWithConstant(1000, 'z'), ['z1']) AS c1
SELECT least([toString(number % 2)], c2, c1)[1], length(least(if(number = 2, ['zz'], [toString(number)]), c2, c1)), least(c2, c1, arrayResize(c1, 1001 - number % 2))[1001] FROM numbers(3);

-- `Dynamic` keeps the types of the selected rows only.
WITH if(number >= 64 AND number < 128, CAST(1.5 AS Dynamic(max_types=2)), CAST('discarded' AS Dynamic(max_types=2))) AS d, least(d, CAST(toInt64(0) AS Dynamic(max_types=2))) AS v
SELECT dynamicType(v), isDynamicElementInSharedData(v), count() FROM numbers(192) GROUP BY 1, 2 ORDER BY 1, 2 SETTINGS max_threads = 1, max_block_size = 192;
SELECT least(d, CAST('z' AS Dynamic(max_types=1))) AS v, isDynamicElementInSharedData(v) FROM format(JSONEachRow, 'n UInt8, d Dynamic(max_types=1)', '{"n":0,"d":"discarded"}\n{"n":1,"d":1}') WHERE n = 1 SETTINGS max_threads = 1;

-- The best constant is chosen only from the first one that is better than the column in some row.
SELECT least(toString(number), 'zz', '1', '0'), greatest(toString(number), '', '1', '2'), least('3', '1', toString(number), '0', '1') FROM numbers(4);
WITH arrayConcat(arrayWithConstant(1000, 'z'), ['z1']) AS c1, arrayConcat(arrayWithConstant(1000, 'z'), ['z2']) AS c2
SELECT least([toString(number % 2)], c1, c2, ['!'])[1], least(c2, ['x'], c1, [toString(number)])[1], least(['0'], c2, c1, if(number = 0, ['zz'], ['0']))[1] FROM numbers(3);
