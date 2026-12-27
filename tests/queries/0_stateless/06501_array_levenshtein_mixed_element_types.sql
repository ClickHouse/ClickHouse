-- Elements of arrays of different types are compared by value: they are cast to the common type.

SELECT '--- arrayLevenshteinDistance ---';
SELECT arrayLevenshteinDistance([1, 2], [1, 2]::Array(Int64));
SELECT arrayLevenshteinDistance([1], [-1, 1]);
SELECT arrayLevenshteinDistance([1, 2, 3], [1, 2, 300]);
SELECT arrayLevenshteinDistance([1., 2.], [1, 2]);
SELECT arrayLevenshteinDistance([1, 2], [1, NULL, 2]::Array(Nullable(Int64)));
SELECT arrayLevenshteinDistance([[1, 2], [3]], [[1, 2]::Array(Int64), [4]]);
SELECT arrayLevenshteinDistance([toDate('2020-01-01')], [toDateTime('2020-01-01 00:00:00', 'UTC')]);
SELECT arrayLevenshteinDistance(materialize([1, 2, 3]), materialize([1, 2, 3]::Array(Int64)));
SELECT arrayLevenshteinDistance([tuple(1, 'a')], [tuple(toInt64(1), 'a')]);
SELECT arrayLevenshteinDistance([map('a', 1)], [map('a', toInt64(1))]);

SELECT '--- arrayLevenshteinDistanceWeighted ---';
SELECT arrayLevenshteinDistanceWeighted([1, 2], [1, 2]::Array(Int64), [1., 1.], [1., 1.]);
SELECT arrayLevenshteinDistanceWeighted([1, 2, 3], [1, 2, 300], [1, 1, 1], [1, 1, 1]);
SELECT arrayLevenshteinDistanceWeighted(materialize([1, 2]), [1, 2]::Array(Int64), [1, 1], [1, 1]);

SELECT '--- arraySimilarity ---';
SELECT arraySimilarity([1, 2], [1, 2]::Array(Int64), [1., 1.], [1., 1.]);
SELECT arraySimilarity([1, 2, 3], [1, 2, 300], [1, 1, 1], [1, 1, 1]);
SELECT arraySimilarity(materialize([1., 2.]), materialize([1, 2]), [1, 1], [1, 1]);

SELECT '--- No common type ---';
SELECT arrayLevenshteinDistance(['1'], [1]);
SELECT arrayLevenshteinDistance([toInt64(1)], [1.]);
SELECT arrayLevenshteinDistance([toFixedString('a', 2)], ['a\0']);

SELECT '--- Decimals and DateTime64 are not cast, because a cast to a common scale can overflow ---';
SELECT arrayLevenshteinDistance([toDecimal32('2500.00', 2)], [toNullable(toDecimal32('1.23', 6))]);
SELECT arrayLevenshteinDistance([toDecimal32('2.50', 2)], [toNullable(toDecimal32('2.5', 6))]);
SELECT arrayLevenshteinDistance([[toDecimal32('2500.00', 2)]], [[toDecimal32('1.23', 6)]]);
SELECT arrayLevenshteinDistance([[toDecimal32('2.50', 2)]], [[toDecimal32('2.5', 6)]]);
SELECT arrayLevenshteinDistance([toDecimal32(999999999, 0)], [toDecimal64(1, 10)]);
SELECT arrayLevenshteinDistance([tuple(toDecimal32('2500.00', 2))], [tuple(toDecimal32('1.23', 6))]);
SELECT arrayLevenshteinDistance([map('a', toDecimal32('2500.00', 2))], [map('a', toDecimal32('1.23', 6))]);
SELECT arrayLevenshteinDistance([toDate32('2299-12-31')], [toDateTime64('2020-01-01 00:00:00', 9, 'UTC')]);
SELECT arrayLevenshteinDistance([toDateTime64('2300-01-01 00:00:00', 0, 'UTC')], [toNullable(toDateTime64('2020-01-01 00:00:00', 9, 'UTC'))]);
SELECT arraySimilarity([toDecimal32('2500.00', 2)], [toNullable(toDecimal32('1.23', 6))], [1.], [1.]);
