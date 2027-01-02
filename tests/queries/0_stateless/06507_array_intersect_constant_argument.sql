-- `arrayIntersect` intersects its constant arguments once per block. The result must be the same as when they are not constant.

SELECT 'order and duplicates';
SELECT arrayIntersect([number, 5, 3, 5, 1, number], [1, 2, 3, 4, 5, 5]) FROM numbers(10);
SELECT arrayIntersect([5, 1, 3, 5, 2], [number, 1, 2, 3, 3, 5]) FROM numbers(10);

SELECT 'NULLs';
SELECT arrayIntersect([NULL, number, NULL], [3, NULL, 4]) FROM numbers(10);
SELECT arrayIntersect([3, NULL, 4], [number, if(number % 2, NULL, 4)]) FROM numbers(10);
SELECT arrayIntersect([if(number % 2, NULL, 4)], [3, NULL, 4], [4, 5]) FROM numbers(10);

SELECT 'comparison with not constant arguments';

WITH [number % 7, number % 5, number % 3, 100] AS a, range(number % 6) AS b, [6, 4, 2, 0, 2, 100] AS c, range(5) AS d
SELECT
    countIf(arrayIntersect(a, c) != arrayIntersect(a, materialize(c))),
    countIf(arrayIntersect(c, a) != arrayIntersect(materialize(c), a)),
    countIf(arrayIntersect(a, c, b) != arrayIntersect(a, materialize(c), b)),
    countIf(arrayIntersect(c, a, d, b) != arrayIntersect(materialize(c), a, materialize(d), b)),
    countIf(arrayIntersect(a, d, b, c) != arrayIntersect(a, materialize(d), b, materialize(c))),
    countIf(notEmpty(arrayIntersect(c, a, d, b))) > 0
FROM numbers(1000);

-- A value that does not fit the type of the result is not in the intersection.
WITH [toInt64(number), toInt64(number) - 256, toInt64(-1)] AS a, [toUInt8(255), toUInt8(0), toUInt8(1), toUInt8(3)] AS c,
    [toInt64(255), toInt64(256), toInt64(257), toInt64(-1), toInt64(3)] AS d, [toUInt8(number % 256)] AS e
SELECT
    countIf(arrayIntersect(a, c) != arrayIntersect(a, materialize(c))),
    countIf(arrayIntersect(d, e) != arrayIntersect(materialize(d), e)),
    countIf(notEmpty(arrayIntersect(a, c)))
FROM numbers(1000);

WITH [if(number % 3 = 0, NULL, number % 7), number % 5] AS a, [4, NULL, 2, NULL] AS c, [2, 4, 5] AS d
SELECT
    countIf(toString(arrayIntersect(a, c)) != toString(arrayIntersect(a, materialize(c)))),
    countIf(toString(arrayIntersect(c, a)) != toString(arrayIntersect(materialize(c), a))),
    countIf(toString(arrayIntersect(c, a, d)) != toString(arrayIntersect(materialize(c), a, materialize(d)))),
    countIf(has(arrayIntersect(c, a), NULL))
FROM numbers(1000);

WITH [toString(number % 7), 'a', toString(number % 5)] AS a, ['4', 'a', '', '2'] AS c
SELECT countIf(arrayIntersect(a, c) != arrayIntersect(a, materialize(c))), countIf(arrayIntersect(c, a) != arrayIntersect(materialize(c), a)) FROM numbers(1000);

WITH [toFixedString(toString(number % 7), 2)] AS a, [toFixedString('4', 2), toFixedString('2', 2)] AS c
SELECT countIf(arrayIntersect(a, c) != arrayIntersect(a, materialize(c))), countIf(arrayIntersect(c, a) != arrayIntersect(materialize(c), a)) FROM numbers(1000);

WITH [toLowCardinality(toString(number % 7)), 'a'] AS a, [toLowCardinality('4'), 'a', '2'] AS c
SELECT countIf(arrayIntersect(a, c) != arrayIntersect(a, materialize(c))), countIf(arrayIntersect(c, a) != arrayIntersect(materialize(c), a)) FROM numbers(1000);

WITH [toDate('2020-01-01') + number % 7] AS a, [toDate('2020-01-05'), toDate('2020-01-03')] AS c
SELECT countIf(arrayIntersect(a, c) != arrayIntersect(a, materialize(c))), countIf(arrayIntersect(c, a) != arrayIntersect(materialize(c), a)) FROM numbers(1000);

WITH [toDecimal64(number % 7, 2), toDecimal64(1.5, 2)] AS a, [toDecimal64(4, 2), toDecimal64(1.5, 2)] AS c
SELECT countIf(arrayIntersect(a, c) != arrayIntersect(a, materialize(c))), countIf(arrayIntersect(c, a) != arrayIntersect(materialize(c), a)) FROM numbers(1000);

WITH [(number % 7, toString(number % 7)), (1, 'x')] AS a, [(4, '4'), (1, 'x'), (2, '3')] AS c
SELECT countIf(arrayIntersect(a, c) != arrayIntersect(a, materialize(c))), countIf(arrayIntersect(c, a) != arrayIntersect(materialize(c), a)) FROM numbers(1000);

WITH [range(number % 7), [10]] AS a, [[0, 1, 2], [10], []] AS c
SELECT countIf(arrayIntersect(a, c) != arrayIntersect(a, materialize(c))), countIf(arrayIntersect(c, a) != arrayIntersect(materialize(c), a)) FROM numbers(1000);

SELECT 'empty arrays';
SELECT countIf(notEmpty(arrayIntersect(range(number % 3), emptyArrayUInt64()))), countIf(notEmpty(arrayIntersect(emptyArrayUInt64(), range(number % 3), [1, 2]))) FROM numbers(1000);

SELECT 'constants without common values';
SELECT arrayIntersect([number, 1, 2], [1, 3], [2, 4]), arrayIntersect([number, NULL], [1, NULL], [2]) FROM numbers(8);

SELECT 'many common values';
WITH arraySort(x -> cityHash64(x), range(1000)) AS c, arrayMap(x -> (541 * x + number) % 1000, range(1000)) AS many, [number % 1000, 5, 7] AS few
SELECT
    countIf(arrayIntersect(c, many) != arrayIntersect(materialize(c), many)),
    countIf(arrayIntersect(c, few) != arrayIntersect(materialize(c), few)),
    countIf(arrayIntersect(c, many, few) != arrayIntersect(materialize(c), many, few)),
    countIf(arrayIntersect(many, few, c) != arrayIntersect(many, few, materialize(c)))
FROM numbers(100);

SELECT 'a constant longer than the block';
SELECT arrayIntersect([number, number, 500], range(100000)) FROM numbers(8);
SELECT arrayIntersect(range(100000), [500, number], [number, 1000]) FROM numbers(8);

SELECT 'small blocks';
WITH [number % 7, number % 5] AS a, [6, 4, 2, 0] AS c
SELECT countIf(arrayIntersect(c, a) != arrayIntersect(materialize(c), a)) FROM numbers(100) SETTINGS max_block_size = 3;
WITH [number % 7, number % 5] AS a, [6, 4, 2, 0] AS c
SELECT countIf(arrayIntersect(c, a) != arrayIntersect(materialize(c), a)) FROM numbers(100) SETTINGS max_block_size = 8;
