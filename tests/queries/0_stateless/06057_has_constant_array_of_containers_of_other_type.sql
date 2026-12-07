-- A constant array of containers searched for a container of a different type: `has`, `indexOf`, `countEqual`,
-- `indexOfAssumeSorted`, `notHas`, `mapContainsKey` and `mapContainsValue` must agree with the same call over a
-- non-constant array, and with `=` (the `arrayExists` column, rewritten to `has` only in the last section).

SET optimize_rewrite_array_exists_to_has = 0;

SELECT 'Tuple(Date) vs Tuple(DateTime)';
WITH [tuple(toDate('2020-01-01'))] AS c, tuple(toDateTime('2020-01-01 00:00:00')) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);
WITH [tuple(toDate('2020-01-01'))] AS c, tuple(toDateTime('2020-01-01 12:00:00')) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);

SELECT 'Array(Array(Date)) vs Array(DateTime)';
WITH [[toDate('2020-01-01')]] AS c, [toDateTime('2020-01-01 00:00:00')] AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);

SELECT 'Tuple(Decimal(9, 2)) vs Tuple(Int64)';
WITH [tuple(toDecimal32('1.00', 2))] AS c, tuple(toInt64(1)) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);
WITH [tuple(toDecimal32('1.01', 2))] AS c, tuple(toInt64(1)) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);
WITH [tuple(toDecimal32('1.50', 2))] AS c, tuple(toDecimal64('1.5000', 4)) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);
WITH [tuple(toDecimal32('1.50', 2))] AS c, tuple(toDecimal32('1.5000', 4)) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);
-- Decimals keep their own scale: their common type `Decimal(38, 30)` cannot hold 1e37, which a non-constant array
-- (cast to it) fails on, so these rows compare a constant array with `=` only.
WITH [tuple(toDecimal128('10000000000000000000000000000000000000', 0))] AS c, tuple(toDecimal128(1, 30)) AS n SELECT has(c, n), arrayExists(x -> x = n, c);
WITH [tuple(toDecimal128('10000000000000000000000000000000000000', 0), toDate('2020-01-01'))] AS c, tuple(toDecimal128(1, 30), toDateTime('2020-01-01 00:00:00')) AS n SELECT has(c, n), arrayExists(x -> x = n, c);
WITH [tuple(toDecimal256('10000000000000000000000000000000000000000', 0))] AS c, tuple(toDecimal256(1, 40)) AS n SELECT has(c, n), arrayExists(x -> x = n, c);
WITH [tuple(toDecimal128(1, 0), toDate('2020-01-01'))] AS c, tuple(toDecimal128(1, 30), toDateTime('2020-01-01 00:00:00')) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);
-- `Decimal512` members: a scale above 76, a value wider than 76 digits, and a `Decimal512` next to a `Decimal256`.
WITH [tuple(CAST(1 AS Decimal(100, 80)))] AS c, tuple(toDecimal32(1, 2)) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);
WITH [tuple(CAST(concat('1', repeat('0', 100)) AS Decimal(153, 0)))] AS c, tuple(toDecimal32(1, 0)) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);
WITH [tuple(CAST(1 AS Decimal(100, 80)))] AS c, tuple(toDecimal256(1, 70)) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);

SELECT 'Tuple(UInt8) vs Tuple(Int8)';
WITH [tuple(1)] AS c, tuple(toInt8(1)) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);
WITH [tuple(255)] AS c, tuple(toInt8(-1)) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);

SELECT 'Tuple(Int32) vs Tuple(Float64)';
WITH [tuple(toInt32(1))] AS c, tuple(toFloat64(1)) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);

SELECT 'Tuple(Date) vs Tuple(Date32)';
WITH [tuple(toDate('2020-01-01'))] AS c, tuple(toDate32('2020-01-01')) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);

SELECT 'Map(UInt8, Date) vs Map(UInt8, DateTime)';
WITH [map(1, toDate('2020-01-01'))] AS c, map(1, toDateTime('2020-01-01 00:00:00')) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);

SELECT 'nested Tuple';
WITH [tuple(tuple(toDate('2020-01-01')), 1)] AS c, tuple(tuple(toDateTime('2020-01-01 00:00:00')), toInt8(1)) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);

SELECT 'Tuple(Enum8) vs Tuple(String)';
WITH [tuple(CAST('a', 'Enum8(\'a\' = 1)'))] AS c, tuple('a') AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);

SELECT 'Tuple(DateTime64) vs Tuple(DateTime)';
WITH [tuple(toDateTime64('2020-01-01 00:00:00', 3))] AS c, tuple(toDateTime('2020-01-01 00:00:00')) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);
WITH [tuple(toDateTime64('2020-01-01 00:00:00.5', 3))] AS c, tuple(toDateTime('2020-01-01 00:00:00')) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);
WITH [tuple(toDateTime('2020-01-01 00:00:00'))] AS c, tuple(toDateTime64('2020-01-01 00:00:00', 9)) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);

SELECT 'Tuple(Date) vs Tuple(DateTime64)';
WITH [tuple(toDate('2149-06-06'))] AS c, tuple(toDateTime64('2149-06-06 00:00:00', 9)) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);

SELECT 'Tuple(Time) vs Tuple(Time64)';
WITH [tuple(CAST('12:34:56', 'Time'))] AS c, tuple(CAST('12:34:56', 'Time64(3)')) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);
WITH [tuple(CAST('12:34:56', 'Time'))] AS c, tuple(CAST('12:34:56.5', 'Time64(3)')) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);
WITH [tuple(CAST('12:34:56', 'Time64(3)'))] AS c, tuple(CAST('12:34:56', 'Time')) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);

SELECT 'Tuple(DateTime) vs Tuple(Time)';
WITH [tuple(toDateTime('1970-01-01 12:34:56', 'UTC'))] AS c, tuple(CAST('12:34:56', 'Time')) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c) SETTINGS session_timezone = 'UTC';
WITH [tuple(CAST('12:34:56', 'Time'))] AS c, tuple(toDateTime('1970-01-01 12:34:56', 'UTC')) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c) SETTINGS session_timezone = 'UTC';
WITH [tuple(toDateTime('1970-01-01 12:34:57', 'UTC'))] AS c, tuple(CAST('12:34:56', 'Time')) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c) SETTINGS session_timezone = 'UTC';
WITH [tuple(toDateTime('1970-01-01 12:34:56', 'UTC'))] AS c, tuple(CAST('12:34:56', 'Time64(3)')) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c) SETTINGS session_timezone = 'UTC';
WITH [tuple(CAST('12:34:56', 'Time64(3)'))] AS c, tuple(toDateTime('1970-01-01 12:34:56', 'UTC')) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c) SETTINGS session_timezone = 'UTC';

SELECT 'Tuple(DateTime64) vs Tuple(Time)';
WITH [tuple(toDateTime64('1970-01-01 12:34:56', 3, 'UTC'))] AS c, tuple(CAST('12:34:56', 'Time')) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c) SETTINGS session_timezone = 'UTC';
WITH [tuple(CAST('12:34:56', 'Time'))] AS c, tuple(toDateTime64('1970-01-01 12:34:56', 3, 'UTC')) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c) SETTINGS session_timezone = 'UTC';

SELECT 'Tuple(Date32) vs Tuple(DateTime64)';
WITH [tuple(toDate32('2020-01-01'))] AS c, tuple(toDateTime64('2020-01-01 00:00:00', 3)) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);
WITH [tuple(toDateTime64('2020-01-01 00:00:00', 3))] AS c, tuple(toDate32('2020-01-01')) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);

SELECT 'Tuple(Enum8) vs Tuple(FixedString)';
WITH [tuple(CAST('a', 'Enum8(\'a\' = 1)'))] AS c, tuple(toFixedString('a', 1)) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);
WITH [tuple(toFixedString('a', 1))] AS c, tuple(CAST('a', 'Enum8(\'a\' = 1)')) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);
-- The padding of a `FixedString` is stripped by the cast to `String`, as in `has` over a non-constant array.
WITH [tuple(CAST('a', 'Enum8(\'a\' = 1)'))] AS c, tuple(toFixedString('a', 2)) AS n SELECT has(c, n), has(materialize(c), n);

SELECT 'members that keep their own types';
-- `DateTime64` members of different scales compare scale-aware as they are (a cast to the larger scale saturates),
-- and the string family keeps the comparison it has; a non-constant array differs in both, so `=` is the oracle.
WITH [tuple(toDateTime64('2299-12-31 00:00:00', 0, 'UTC'))] AS c, tuple(toDateTime64('2262-04-11 23:47:16.854775807', 9, 'UTC')) AS n SELECT has(c, n), arrayExists(x -> x = n, c);
WITH [tuple(toDateTime64('2020-01-01 00:00:00', 0, 'UTC'))] AS c, tuple(toDateTime64('2020-01-01 00:00:00', 9, 'UTC')) AS n SELECT has(c, n), arrayExists(x -> x = n, c);
WITH [tuple(toFixedString('V0', 3))] AS c, tuple('V0\0') AS n SELECT has(c, n), arrayExists(x -> x = n, c);

SELECT 'Nullable';
WITH [toNullable(tuple(1)), NULL] AS c, tuple(toInt8(1)) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);
WITH [tuple(1)] AS c, toNullable(tuple(toInt8(1))) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);

SELECT 'indexOf, countEqual, indexOfAssumeSorted, notHas';
WITH [tuple(1), tuple(2), tuple(2)] AS c, tuple(toInt8(2)) AS n SELECT indexOf(c, n), indexOf(materialize(c), n), arrayFirstIndex(x -> x = n, c);
WITH [tuple(1), tuple(2), tuple(2)] AS c, tuple(toInt8(2)) AS n SELECT countEqual(c, n), countEqual(materialize(c), n), arrayCount(x -> x = n, c);
WITH [tuple(1), tuple(2), tuple(3)] AS c, tuple(toInt8(2)) AS n SELECT indexOfAssumeSorted(c, n), indexOfAssumeSorted(materialize(c), n), arrayFirstIndex(x -> x = n, c);
WITH [tuple(1)] AS c, tuple(toInt8(1)) AS n SELECT notHas(c, n), notHas(materialize(c), n), NOT arrayExists(x -> x = n, c);
WITH [tuple(CAST('z', 'Enum8(\'z\' = 1, \'a\' = 2, \'m\' = 3)')), tuple(CAST('a', 'Enum8(\'z\' = 1, \'a\' = 2, \'m\' = 3)')), tuple(CAST('m', 'Enum8(\'z\' = 1, \'a\' = 2, \'m\' = 3)'))] AS c, tuple('z') AS n SELECT indexOfAssumeSorted(c, n), indexOfAssumeSorted(materialize(c), n), arrayFirstIndex(x -> x = n, c);

SELECT 'mapContainsKey, mapContainsValue';
WITH map(tuple(toDate('2020-01-01')), 1) AS m, tuple(toDateTime('2020-01-01 00:00:00')) AS n SELECT mapContainsKey(m, n), mapContainsKey(materialize(m), n), arrayExists(x -> x = n, mapKeys(m));
WITH map(1, tuple(toDate('2020-01-01'))) AS m, tuple(toDateTime('2020-01-01 00:00:00')) AS n SELECT mapContainsValue(m, n), mapContainsValue(materialize(m), n), arrayExists(x -> x = n, mapValues(m));

SELECT 'non-constant needle';
SELECT has([tuple(toDate('2020-01-01')), tuple(toDate('2020-01-02'))], tuple(d)), arrayExists(x -> x = tuple(d), [tuple(toDate('2020-01-01')), tuple(toDate('2020-01-02'))])
FROM (SELECT toDateTime('2020-01-01 00:00:00') + number * 43200 AS d FROM numbers(4));

SELECT 'arrayExists rewritten to has';
SET optimize_rewrite_array_exists_to_has = 1;
SELECT arrayExists(x -> x = tuple(CAST('2020-01-01 00:00:00' AS DateTime)), [tuple(CAST('2020-01-01' AS Date))]);
SELECT arrayExists(x -> x = [CAST('2020-01-01 00:00:00' AS DateTime)], [[CAST('2020-01-01' AS Date)]]);
SELECT arrayExists(x -> x = tuple(CAST(1 AS Int64)), [tuple(CAST('1.00' AS Decimal(9, 2)))]);
SELECT arrayExists(x -> x = tuple(toDecimal128(1, 30)), [tuple(toDecimal128('10000000000000000000000000000000000000', 0))]);
SELECT arrayExists(x -> x = tuple(toDateTime('2020-01-01 00:00:00')), [tuple(toDateTime64('2020-01-01 00:00:00', 3))]);
SELECT arrayExists(x -> x = tuple(toFixedString('a', 1)), [tuple(CAST('a', 'Enum8(\'a\' = 1)'))]);
SELECT arrayExists(x -> x = tuple(CAST('12:34:56', 'Time')), [tuple(toDateTime('1970-01-01 12:34:56', 'UTC'))]) SETTINGS session_timezone = 'UTC';
SELECT arrayExists(x -> x = tuple(toDecimal32(1, 2)), [tuple(CAST(1 AS Decimal(100, 80)))]);
