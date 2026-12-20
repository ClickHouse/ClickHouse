-- An empty tuple holds no data, so an array can hold trillions of them in no memory.
-- A key holding such an array must be serialized without visiting every element.

-- The key would take 2.75 TB, so its allocation fails at once.
WITH toUInt64(ignore(number)) AS z,
     arrayWithConstant(42007935 + z, tuple()) AS a,
     arrayFlatten(replicate(a, arrayWithConstant(65537 + z, tuple()))) AS b
SELECT count() FROM numbers(2) GROUP BY toNullable(tuple(b))
SETTINGS max_memory_usage = 1000000000; -- { serverError MEMORY_LIMIT_EXCEEDED }

WITH toUInt64(ignore(number)) AS z,
     arrayWithConstant(42007935 + z, tuple()) AS a,
     arrayFlatten(replicate(a, arrayWithConstant(65537 + z, tuple()))) AS b
SELECT count() FROM numbers(1) GROUP BY tuple(b, toNullable(number))
SETTINGS max_memory_usage = 1000000000; -- { serverError MEMORY_LIMIT_EXCEEDED }

-- The same for non-NULL `Nullable` empty tuples, which need no null map.
WITH toUInt64(ignore(number)) AS z,
     arrayWithConstant(42007935 + z, toNullable(tuple())) AS a,
     arrayFlatten(replicate(a, arrayWithConstant(65537 + z, tuple()))) AS b
SELECT count() FROM numbers(1) GROUP BY toNullable(tuple(b))
SETTINGS max_memory_usage = 1000000000; -- { serverError MEMORY_LIMIT_EXCEEDED }

-- 2^64 - 1 empty tuples do not fit in any allocation. Doubling the array and adding one element 64 times builds them at once.
SELECT count() FROM numbers(1)
GROUP BY arrayFold((acc, i) -> arrayConcat(acc, acc, [tuple()]), range(64 + toUInt64(ignore(number))), CAST([] AS Array(Tuple())))
SETTINGS max_memory_usage = 1000000000; -- { serverError CANNOT_ALLOCATE_MEMORY }

SELECT count() FROM numbers(1)
GROUP BY toNullable(tuple(arrayFold((acc, i) -> arrayConcat(acc, acc, [tuple()]), range(64 + toUInt64(ignore(number))), CAST([] AS Array(Tuple())))))
SETTINGS max_memory_usage = 1000000000; -- { serverError CANNOT_ALLOCATE_MEMORY }

-- Two bytes for each of 2^64 - 1 elements: the size itself overflows.
SELECT count() FROM numbers(1)
GROUP BY arrayFold((acc, i) -> arrayConcat(acc, acc, [tuple(tuple(), tuple())]), range(64 + toUInt64(ignore(number))), CAST([] AS Array(Tuple(Tuple(), Tuple()))))
SETTINGS max_memory_usage = 1000000000; -- { serverError TOO_LARGE_ARRAY_SIZE }

SELECT count() FROM numbers(1)
GROUP BY arrayFold((acc, i) -> arrayConcat(acc, acc, [tuple(toNullable(tuple()))]), range(64 + toUInt64(ignore(number))), CAST([] AS Array(Tuple(Nullable(Tuple())))))
SETTINGS max_memory_usage = 1000000000; -- { serverError TOO_LARGE_ARRAY_SIZE }

-- `Array(Nothing)` elements take no memory either: 2^63 of them do not fit in any allocation.
SELECT count() FROM numbers(1)
GROUP BY arrayFold((acc, i) -> arrayConcat(acc, acc), range(63 + toUInt64(ignore(number))), arrayResize(materialize([]), 1))
SETTINGS max_memory_usage = 1000000000; -- { serverError CANNOT_ALLOCATE_MEMORY }

SELECT count() FROM numbers(1)
GROUP BY toNullable(tuple(arrayFold((acc, i) -> arrayConcat(acc, acc), range(63 + toUInt64(ignore(number))), arrayResize(materialize([]), 1))))
SETTINGS max_memory_usage = 1000000000; -- { serverError CANNOT_ALLOCATE_MEMORY }

-- Such an array cannot be converted to a literal either, for example as the value of a scalar subquery.
SELECT count() FROM numbers(1)
GROUP BY (SELECT toNullable(tuple(arrayFold((acc, i) -> arrayConcat(acc, acc), range(63 + toUInt64(ignore(number))), arrayResize(materialize([]), 1)))) FROM numbers(8) LIMIT 1)
SETTINGS max_memory_usage = 1000000000; -- { serverError TOO_LARGE_ARRAY_SIZE }

-- Small arrays group and serialize as before.
SELECT k, count() FROM (SELECT toNullable(tuple(arrayWithConstant(number % 3, tuple()))) AS k FROM numbers(7)) GROUP BY k ORDER BY k;
SELECT k, count() FROM (SELECT arrayWithConstant(number % 3, tuple(tuple(), tuple())) AS k FROM numbers(7)) GROUP BY k ORDER BY k;
SELECT k IS NULL, count() FROM (SELECT if(number = 0, NULL, toNullable(tuple(arrayWithConstant(2, tuple())))) AS k FROM numbers(3)) GROUP BY k ORDER BY 1;
SELECT arraySort(groupUniqArray(arrayWithConstant(number % 2 + 1, tuple()))) FROM numbers(4);
SELECT hex(groupUniqArrayState(arrayWithConstant(3 + toUInt64(ignore(number)), tuple()))) FROM numbers(1);
SELECT hex(groupUniqArrayState(arrayWithConstant(3 + toUInt64(ignore(number)), tuple(tuple(), tuple())))) FROM numbers(1);
SELECT k, count() FROM (SELECT arrayWithConstant(number % 3, toNullable(tuple())) AS k FROM numbers(7)) GROUP BY k ORDER BY k;
SELECT k, count() FROM (SELECT if(number % 2 = 0, [toNullable(tuple()), tuple()], [tuple(), NULL]) AS k FROM numbers(4)) GROUP BY k ORDER BY k;
SELECT hex(groupUniqArrayState(arrayWithConstant(3 + toUInt64(ignore(number)), toNullable(tuple())))) FROM numbers(1);
SELECT hex(groupUniqArrayState(arrayWithConstant(3 + toUInt64(ignore(number)), tuple(toNullable(tuple()), tuple())))) FROM numbers(1);
SELECT length(hex(s)), cityHash64(hex(s)) FROM (SELECT groupUniqArrayState(arrayWithConstant(100000 + toUInt64(ignore(number)), toNullable(tuple()))) AS s FROM numbers(1));
SELECT count() FROM numbers(2) GROUP BY toNullable(tuple(arrayResize(CAST([] AS Array(Nothing)), 3 + toUInt64(ignore(number)))));
