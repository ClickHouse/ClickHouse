-- A row expanded by a nested `-Array` occupies its bucket only if at least one of its elements
-- passes the nested `-If` conditions under `-Array`. An untouched `groupBitAnd` state returns 255.

SELECT 'empty array';
SELECT concat('[', groupBitAndArraySparkbar(3, 0, 2)(number, if(number = 1, [], [toUInt8(1)])), ']') FROM numbers(3);
SELECT concat('[', groupBitAndArraySparkbar(3, 0, 2)(number, if(number = 1, [], [toUInt8(1)])), ']') FROM numbers(3) SETTINGS max_block_size = 1;

SELECT 'all arrays empty';
SELECT concat('[', groupBitAndArraySparkbar(3, 0, 2)(number, CAST([], 'Array(UInt8)')), ']') FROM numbers(3);

SELECT 'all elements rejected by the inner -If';
SELECT concat('[', groupBitAndIfArraySparkbar(3, 0, 2)(number, [toUInt8(1)], [number != 1]), ']') FROM numbers(3);
SELECT concat('[', groupBitAndIfArraySparkbar(3, 0, 2)(number, [toUInt8(1)], [number != 1]), ']') FROM numbers(3) SETTINGS max_block_size = 1;
SELECT concat('[', groupBitAndIfSparkbar(3, 0, 2)(number, toUInt8(1), number != 1), ']') FROM numbers(3);

SELECT 'some elements pass';
SELECT concat('[', groupBitAndIfArraySparkbar(3, 0, 2)(number, [toUInt8(1), toUInt8(1)], [number != 1, 1]), ']') FROM numbers(3);

SELECT 'nullable inner condition';
SELECT concat('[', groupBitAndIfArraySparkbar(3, 0, 2)(number, [toUInt8(1)], [if(number = 1, NULL, 1)]), ']') FROM numbers(3);

SELECT 'outer -If over -Array';
SELECT concat('[', groupBitAndArrayIfSparkbar(3, 0, 2)(number, if(number = 1, [], [toUInt8(1)]), number != 0), ']') FROM numbers(3);

SELECT 'nested -Array -Array';
SELECT concat('[', groupBitAndArrayArraySparkbar(3, 0, 2)(number, if(number = 1, [CAST([], 'Array(UInt8)')], [[toUInt8(1)]])), ']') FROM numbers(3);

SELECT 'grouped';
SELECT number % 2 AS k, concat('[', groupBitAndIfArraySparkbar(3, 0, 2)(intDiv(number, 2), [toUInt8(1)], [intDiv(number, 2) != 1]), ']')
FROM numbers(6) GROUP BY k ORDER BY k;

SELECT 'merged states';
SELECT concat('[', groupBitAndIfArraySparkbarMerge(3, 0, 2)(s), ']')
FROM
(
    SELECT groupBitAndIfArraySparkbarState(3, 0, 2)(number, [toUInt8(1)], [number != 1]) AS s FROM numbers(3) GROUP BY number
);
