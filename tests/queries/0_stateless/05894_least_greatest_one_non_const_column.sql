-- `least` and `greatest` of one non-constant argument and constant ones: the first of equal best arguments wins.

SELECT least(toString(number), '3', '1'), greatest(toString(number), '3', '1'), least('2', toString(number)), greatest('2', toString(number), '2') FROM numbers(4);
SELECT greatest([0.], [-0.], [toFloat64(number) - 1]), least([-0.], [toFloat64(number)], [0.]) FROM numbers(3);
SELECT greatest([nan], [toFloat64(number)], [1.]), least([nan], [toFloat64(number)], [1.]) FROM numbers(3);
SELECT least(tuple(number % 3, 'x'), tuple(1, 'y'), tuple(1, 'x')), greatest(tuple(1, 'y'), tuple(number % 3, 'z')) FROM numbers(3);
SELECT least(if(number % 2 = 0, NULL, toString(number)), '1'), greatest(if(number % 2 = 0, NULL, toString(number)), '1') FROM numbers(4);
SELECT least(toLowCardinality(toString(number)), 'a', '2'), toTypeName(least(toLowCardinality(toString(number)), 'a')) FROM numbers(3);
SELECT sum(cityHash64(least(toString(number), 'b', 'a', 'c'))), sum(cityHash64(greatest(toString(number), 'b', '5', 'c'))) FROM numbers(10000);

-- Arrays of fixed-size values are copied without temporary columns, so these fit in the memory limit.
SELECT sum(length(greatest(arrayWithConstant(number % 2, toUInt8(0)), arrayWithConstant(64, toUInt8(1))))) FROM numbers(65536) SETTINGS max_threads = 1, max_block_size = 65536, max_memory_usage = 16777216;
SELECT sum(length(greatest(arrayWithConstant(number % 2, toNullable(toUInt8(0))), arrayWithConstant(64, toNullable(toUInt8(1)))))) FROM numbers(65536) SETTINGS max_threads = 1, max_block_size = 65536, max_memory_usage = 25165824;

-- Arrays of `Nullable` values with NULL elements, selected from both arguments.
SELECT number, greatest(arrayWithConstant(number % 3, if(number % 2 = 1, NULL, toNullable(toUInt8(number)))), [toNullable(toUInt8(2)), NULL]), least(arrayWithConstant(number % 3, if(number % 2 = 1, NULL, toNullable(toUInt8(number)))), [toNullable(toUInt8(2)), NULL]) FROM numbers(8);
SELECT number, greatest([toNullable(toUInt8(1)), if(number % 2 = 1, NULL, toNullable(toUInt8(number)))], [toNullable(toUInt8(1))]), least([toNullable(toUInt8(1)), if(number % 2 = 1, NULL, toNullable(toUInt8(number)))], [toNullable(toUInt8(1))]) FROM numbers(4);
