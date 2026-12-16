-- The offset of a RANGE frame is a distance in the units of the ORDER BY key, not a value of the key type.

SELECT 'DateTime key, signed integer offset';
SELECT count() OVER (ORDER BY toDateTime(number) RANGE BETWEEN 2 - 1 PRECEDING AND CURRENT ROW) AS c FROM numbers(5) ORDER BY number;
SELECT number, count() OVER (ORDER BY toDateTime(number, 'UTC') RANGE BETWEEN CURRENT ROW AND toInt64(1) FOLLOWING) FROM numbers(5) ORDER BY number;

SELECT 'DateTime key, signed and unsigned offsets give the same frames';
SELECT number,
    arraySort(groupArray(number) OVER (ORDER BY toDateTime(number, 'UTC') RANGE BETWEEN toInt64(2) PRECEDING AND toInt8(1) FOLLOWING)) AS signed_asc,
    arraySort(groupArray(number) OVER (ORDER BY toDateTime(number, 'UTC') RANGE BETWEEN 2 PRECEDING AND 1 FOLLOWING)) AS unsigned_asc,
    arraySort(groupArray(number) OVER (ORDER BY toDateTime(number, 'UTC') DESC RANGE BETWEEN toInt16(1) PRECEDING AND CURRENT ROW)) AS signed_desc,
    arraySort(groupArray(number) OVER (ORDER BY toDateTime(number, 'UTC') DESC RANGE BETWEEN 1 PRECEDING AND CURRENT ROW)) AS unsigned_desc,
    arraySort(groupArray(number) OVER (ORDER BY toNullable(toDateTime(number, 'UTC')) RANGE BETWEEN CURRENT ROW AND 3 - 1 FOLLOWING)) AS signed_nullable,
    arraySort(groupArray(number) OVER (ORDER BY toNullable(toDateTime(number, 'UTC')) RANGE BETWEEN CURRENT ROW AND 2 FOLLOWING)) AS unsigned_nullable
FROM numbers(6) ORDER BY number;

SELECT 'Date32 key, offsets longer than the calendar range: Date32 spans 3652424 days';
SELECT d, count() OVER (ORDER BY d RANGE BETWEEN INTERVAL 3000000 DAY PRECEDING AND CURRENT ROW) FROM (SELECT toDate32('0000-01-01') AS d UNION ALL SELECT toDate32('9999-12-31')) ORDER BY d;
SELECT d, count() OVER (ORDER BY d RANGE BETWEEN 3000000 PRECEDING AND CURRENT ROW) FROM (SELECT toDate32('0000-01-01') AS d UNION ALL SELECT toDate32('9999-12-31')) ORDER BY d;
SELECT d, count() OVER (ORDER BY d RANGE BETWEEN CURRENT ROW AND 3000000 FOLLOWING) FROM (SELECT toDate32('0000-01-01') AS d UNION ALL SELECT toDate32('9999-12-31')) ORDER BY d;
SELECT d, count() OVER (ORDER BY d RANGE BETWEEN 3652423 PRECEDING AND CURRENT ROW) FROM (SELECT toDate32('0000-01-01') AS d UNION ALL SELECT toDate32('9999-12-31')) ORDER BY d;
SELECT d, count() OVER (ORDER BY d RANGE BETWEEN 3652424 PRECEDING AND CURRENT ROW) FROM (SELECT toDate32('0000-01-01') AS d UNION ALL SELECT toDate32('9999-12-31')) ORDER BY d;
SELECT d, count() OVER (ORDER BY d DESC RANGE BETWEEN 3652424 PRECEDING AND CURRENT ROW) FROM (SELECT toDate32('0000-01-01') AS d UNION ALL SELECT toDate32('9999-12-31')) ORDER BY d;
SELECT d, count() OVER (ORDER BY toNullable(d) RANGE BETWEEN INTERVAL 3652424 DAY PRECEDING AND CURRENT ROW) FROM (SELECT toDate32('0000-01-01') AS d UNION ALL SELECT toDate32('9999-12-31')) ORDER BY d;

SELECT 'Date32 key, the largest offsets that fit Int32';
SELECT d, count() OVER (ORDER BY d RANGE BETWEEN INTERVAL 306783378 WEEK PRECEDING AND CURRENT ROW) FROM (SELECT toDate32('0000-01-01') AS d UNION ALL SELECT toDate32('9999-12-31')) ORDER BY d;
SELECT d, count() OVER (ORDER BY d RANGE BETWEEN 2147483646 PRECEDING AND 2147483646 FOLLOWING) FROM (SELECT toDate32('0000-01-01') AS d UNION ALL SELECT toDate32('9999-12-31')) ORDER BY d;

SELECT 'Enum and Interval keys: the offset need not be a value of the key type';
SELECT e, count() OVER (ORDER BY e RANGE BETWEEN 4 PRECEDING AND CURRENT ROW) FROM (SELECT CAST(number % 3 + 1 AS Enum8('a' = 1, 'b' = 2, 'c' = 3)) AS e FROM numbers(3)) ORDER BY e;
SELECT number, count() OVER (ORDER BY toIntervalDay(number) RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM numbers(3) ORDER BY number;

SELECT 'Bool key keeps its own conversion, which takes any nonzero offset as true';
SELECT b, count() OVER (ORDER BY b RANGE BETWEEN 256 PRECEDING AND CURRENT ROW) FROM (SELECT CAST(number % 2 AS Bool) AS b FROM numbers(3)) ORDER BY b;

SELECT 'Still rejected';
SELECT count() OVER (ORDER BY toDateTime(number) RANGE BETWEEN toInt64(-1) PRECEDING AND CURRENT ROW) FROM numbers(5); -- { serverError BAD_ARGUMENTS }
SELECT count() OVER (ORDER BY toUInt8(number) RANGE BETWEEN 300 PRECEDING AND CURRENT ROW) FROM numbers(5); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT count() OVER (ORDER BY CAST(number % 3 + 1 AS Enum8('a' = 1, 'b' = 2, 'c' = 3)) RANGE BETWEEN 200 PRECEDING AND CURRENT ROW) FROM numbers(3); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT count() OVER (ORDER BY toIntervalDay(number) RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW) FROM numbers(3); -- { serverError BAD_ARGUMENTS }
