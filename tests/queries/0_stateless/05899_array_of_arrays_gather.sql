-- `array` of arrays: when only one argument has elements, the result shares its nested column, otherwise the elements are copied per array.

SELECT [[], [zero]], [[zero, 1], [2]], [['a'], [toString(zero)]] FROM zeros(3);
SELECT sum(cityHash64([[number], range(number % 4), []])), sum(cityHash64([[toString(number)], ['x', 'y']])), sum(cityHash64([[number % 2 = 0 ? NULL : number], [1]])) FROM numbers(100000);
SELECT sum(cityHash64([range(number % 300), [number]])), sum(cityHash64([[repeat('x', number % 500)], ['y']])) FROM numbers(20000);
SELECT [[toLowCardinality(toString(number))], []], [[map('k', number)], [map()]], [[(number, 'x')], []] FROM numbers(3);
SELECT length(arrayFlatten([arrayFilter((x, y) -> y < 2, [big_s], [n.number]), arrayFilter((x, y) -> y > 5, [small_s], [n.number])])) FROM (SELECT groupArrayState(repeat('x', 1000000)) AS big_s, groupArrayState('x') AS small_s FROM numbers(30)) AS s CROSS JOIN numbers(1) AS n SETTINGS max_memory_usage = 60000000;
-- One large string among many empty ones in one argument: the nested column of the argument is shared, not copied.
SELECT sum(cityHash64([[s], []])) FROM (SELECT arrayJoin(arrayConcat([repeat('x', 1000000)], arrayResize([''], 9999))) AS s) SETTINGS max_block_size = 10000, max_memory_usage = 12000000;
SELECT [([number], 1), ([], 2)], [([], 'a'), ([toString(number)], 'b')] FROM numbers(3);
SELECT sum(cityHash64([([number], 1), ([], 2)])) FROM numbers(100000);
SELECT [[toFixedString(toString(number), 3)], [toFixedString('ab', 3), toFixedString('c', 3)]], [[toDecimal64(number, 2)], [toDecimal64(1, 2)]], [[toUUID('00000000-0000-0000-0000-000000000001')], [], [toUUID('00000000-0000-0000-0000-000000000002')]] FROM numbers(3);
SELECT sum(cityHash64([range(number % 5), [number], range(number % 3)])) FROM numbers(100000);
-- The nested column is not shared when the versions of aggregate function states differ: `Array` of version 1 and of version 0.
SELECT finalizeAggregation(arrayJoin(groupArray(s))) FROM (SELECT arrayJoin(arrayFlatten([[]::Array(AggregateFunction(1, uniq, UInt64)), [uniqState(number)::AggregateFunction(0, uniq, UInt64)]])) AS s FROM numbers(10));
