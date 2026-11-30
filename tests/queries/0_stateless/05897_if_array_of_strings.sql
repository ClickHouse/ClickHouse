-- `if` of two arrays of the same type: constant and non-constant branches, short and long strings.

SELECT if(number % 2, ['a'], []::Array(String)), if(number % 3 = 0, materialize(['x', 'yy']), ['z']) FROM numbers(4);
SELECT if(number % 2, [toString(number)], arrayMap(x -> repeat('x', x), range(number % 3))) FROM numbers(5);
SELECT if(number % 2, [[number], []], [[1, 2]]), if(number % 2, [map('k', number)], [map()]) FROM numbers(3);
SELECT sum(cityHash64(if(number % 2, ['Hello', 'World'], ['a', 'b', 'c']))), sum(cityHash64(if(number % 3 = 0, materialize(['Hello', 'World']), ['a', 'b', 'c']))) FROM numbers(10000);
SELECT sum(length(arrayStringConcat(if(number % 5 = 0, [repeat('a', 1000)], ['b'])))) FROM numbers(10000);
