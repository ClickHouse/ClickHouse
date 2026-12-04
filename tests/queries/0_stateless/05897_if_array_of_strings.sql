-- `if` of two arrays of the same type: constant and non-constant branches, short and long strings.

SELECT if(number % 2, ['a'], []::Array(String)), if(number % 3 = 0, materialize(['x', 'yy']), ['z']) FROM numbers(4);
SELECT if(number % 2, [toString(number)], arrayMap(x -> repeat('x', x), range(number % 3))) FROM numbers(5);
SELECT if(number % 2, [[number], []], [[1, 2]]), if(number % 2, [map('k', number)], [map()]) FROM numbers(3);
SELECT sum(cityHash64(if(number % 2, ['Hello', 'World'], ['a', 'b', 'c']))), sum(cityHash64(if(number % 3 = 0, materialize(['Hello', 'World']), ['a', 'b', 'c']))) FROM numbers(10000);
SELECT sum(length(arrayStringConcat(if(number % 5 = 0, [repeat('a', 1000)], ['b'])))) FROM numbers(10000);

-- The unselected branch holds a large aggregate state (not counted by `byteSize`), so it is not gathered.
SELECT length(if(n.number = 2, arrayFilter((x, y) -> y < 2, [big_s], [n.number]), arrayWithConstant(1, small_s)))
FROM (SELECT groupArrayState(repeat('x', 1000000)) AS big_s, groupArrayState('x') AS small_s FROM numbers(30)) AS s
CROSS JOIN numbers(1) AS n
SETTINGS max_memory_usage = 60000000, short_circuit_function_evaluation = 'disable';
-- The arrays of the selected rows are copied without temporary columns, so these fit in the memory limits.
SELECT sum(length(if(number % 2, arrayWithConstant(12, 'aa'), arrayWithConstant(12, 'bb')))) FROM numbers(65536) SETTINGS max_threads = 1, max_block_size = 65536, max_memory_usage = 14000000, max_untracked_memory = 1;
SELECT sum(length(if(number % 2, arrayWithConstant(48, toNullable(toUInt8(1))), arrayWithConstant(48, toNullable(toUInt8(2)))))) FROM numbers(65536) SETTINGS max_threads = 1, max_block_size = 65536, max_memory_usage = 20000000, max_untracked_memory = 1;
SELECT sum(length(if(number % 2, arrayWithConstant(8, toFixedString('a', 48)), arrayWithConstant(8, toFixedString('b', 48))))) FROM numbers(65536) SETTINGS max_threads = 1, max_block_size = 65536, max_memory_usage = 40000000, max_untracked_memory = 1;
