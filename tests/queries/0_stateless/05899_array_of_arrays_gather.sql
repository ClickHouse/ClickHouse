-- `array` of arrays: short arrays of fixed-size values and strings are gathered, other ones are copied per array.

SELECT [[], [zero]], [[zero, 1], [2]], [['a'], [toString(zero)]] FROM zeros(3);
SELECT sum(cityHash64([[number], range(number % 4), []])), sum(cityHash64([[toString(number)], ['x', 'y']])), sum(cityHash64([[number % 2 = 0 ? NULL : number], [1]])) FROM numbers(100000);
SELECT sum(cityHash64([range(number % 300), [number]])), sum(cityHash64([[repeat('x', number % 500)], ['y']])) FROM numbers(20000);
SELECT [[toLowCardinality(toString(number))], []], [[map('k', number)], [map()]], [[(number, 'x')], []] FROM numbers(3);
SELECT length(arrayFlatten([arrayFilter((x, y) -> y < 2, [big_s], [n.number]), arrayFilter((x, y) -> y > 5, [small_s], [n.number])])) FROM (SELECT groupArrayState(repeat('x', 1000000)) AS big_s, groupArrayState('x') AS small_s FROM numbers(30)) AS s CROSS JOIN numbers(1) AS n SETTINGS max_memory_usage = 60000000;
-- One large string among many empty ones in one argument: the elements are gathered from it without a copy of all of them.
SELECT sum(cityHash64([[s], []])) FROM (SELECT arrayJoin(arrayConcat([repeat('x', 1000000)], arrayResize([''], 9999))) AS s) SETTINGS max_block_size = 10000, max_memory_usage = 8000000;
