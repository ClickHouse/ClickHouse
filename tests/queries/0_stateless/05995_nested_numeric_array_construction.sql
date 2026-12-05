SET max_block_size = 17;

SELECT count(), countIf([[number], [number + 1]] != arrayMap(x -> [x], [number, number + 1])) FROM numbers(257);

WITH range(number % 5) AS a, range((number + 2) % 5) AS b,
    arrayMap(i -> range((number + i) % 5), [toUInt64(0), toUInt64(2)]) AS expected
SELECT count(), countIf([a, b] != expected) FROM numbers(257);

WITH range(0) AS a, range(number % 2) AS b,
    arrayMap(i -> range(i), [toUInt64(0), number % 2]) AS expected
SELECT count(), countIf([a, b] != expected) FROM numbers(257);

WITH toUInt256('6277101735386680763835789423207666416102355444464034512896') + number AS a, a + 17 AS b
SELECT count(), countIf([[a], [b]] != arrayMap(x -> [x], [a, b])) FROM numbers(257);

WITH toDecimal256('12345678901234567890123456789012345678901234567890.1234', 4) + number AS a, -a AS b
SELECT count(), countIf([[a], [b]] != arrayMap(x -> [x], [a, b])) FROM numbers(257);

WITH toDateTime64('2024-01-02 03:04:05', 3, 'UTC') + toIntervalMillisecond(number) AS a,
    a + toIntervalMillisecond(17) AS b
SELECT count(), countIf([[a], [b]] != arrayMap(x -> [x], [a, b])) FROM numbers(257);

WITH [toUInt64(0), toUInt64(9223372036854775808), toUInt64(9218868437227405312), toUInt64(18442240474082181120), toUInt64(9221120237041090561), toUInt64(9218868437227405313), toUInt64(1)] AS bits,
    reinterpretAsFloat64(bits[1 + number % length(bits)]) AS a,
    reinterpretAsFloat64(bits[1 + (number + 2) % length(bits)]) AS b
SELECT count(), countIf(arrayMap(x -> reinterpretAsUInt64(x), arrayFlatten([[a], [b]])) != [reinterpretAsUInt64(a), reinterpretAsUInt64(b)])
FROM numbers(257);

WITH if(number % 3 = 0, NULL, number) AS a, toNullable(number + 1) AS b
SELECT count(), countIf(toJSONString([[a], [b]]) != toJSONString(arrayMap(x -> [x], [a, b]))) FROM numbers(257);

SELECT count(), countIf([[[number]], [[number + 1]]] != arrayMap(x -> [[x]], [number, number + 1])) FROM numbers(257);
SELECT [[], []], [[toUInt64(7)], []];
