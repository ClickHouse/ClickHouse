-- A `Nullable(UInt8)` condition of a nested `-If` over a function that handles `Nullable` arguments itself
-- (`RESPECT NULLS`) stays `Nullable` inside `-Sparkbar`; a `NULL` condition rejects the row.

SELECT concat('[', anyRespectNullsIfSparkbar(3, 0, 2)(number, number + 1, if(number = 1, NULL, toUInt8(1))), ']')
FROM numbers(3);

SELECT concat('[', anyRespectNullsIfSparkbar(3, 0, 2)(number, number + 1, if(number = 1, NULL, toUInt8(number != 2))), ']')
FROM numbers(3);

SELECT concat('[', anyRespectNullsIfSparkbar(3, 0, 2)(number, number + 1, toNullable(toUInt8(1))), ']')
FROM numbers(3);

SELECT number % 2 AS k, concat('[', anyRespectNullsIfSparkbar(4, 0, 7)(number, number + 1, if(number % 3 = 0, NULL, toUInt8(1))), ']')
FROM numbers(8)
GROUP BY k
ORDER BY k;
