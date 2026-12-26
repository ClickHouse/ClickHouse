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

SELECT 'Tuple(UInt8) vs Tuple(Int8)';
WITH [tuple(1)] AS c, tuple(toInt8(1)) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);
WITH [tuple(255)] AS c, tuple(toInt8(-1)) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);

SELECT 'Tuple(DateTime64) vs Tuple(DateTime)';
WITH [tuple(toDateTime64('2020-01-01 00:00:00', 3))] AS c, tuple(toDateTime('2020-01-01 00:00:00')) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);
WITH [tuple(toDateTime64('2020-01-01 00:00:00.5', 3))] AS c, tuple(toDateTime('2020-01-01 00:00:00')) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);

SELECT 'Map(UInt8, Date) vs Map(UInt8, DateTime)';
WITH [map(1, toDate('2020-01-01'))] AS c, map(1, toDateTime('2020-01-01 00:00:00')) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);

SELECT 'nested Tuple';
WITH [tuple(tuple(toDate('2020-01-01')), 1)] AS c, tuple(tuple(toDateTime('2020-01-01 00:00:00')), toInt8(1)) AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);

SELECT 'Tuple(Enum8) vs Tuple(String)';
WITH [tuple(CAST('a', 'Enum8(\'a\' = 1)'))] AS c, tuple('a') AS n SELECT has(c, n), has(materialize(c), n), arrayExists(x -> x = n, c);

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
