-- Elements of arrays of different types are compared by value: they are cast to the common type.

SELECT '--- arrayLevenshteinDistance ---';
SELECT arrayLevenshteinDistance([1, 2], [1, 2]::Array(Int64));
SELECT arrayLevenshteinDistance([1], [-1, 1]);
SELECT arrayLevenshteinDistance([1, 2, 3], [1, 2, 300]);
SELECT arrayLevenshteinDistance([1., 2.], [1, 2]);
SELECT arrayLevenshteinDistance([1, 2], [1, NULL, 2]::Array(Nullable(Int64)));
SELECT arrayLevenshteinDistance([[1, 2], [3]], [[1, 2]::Array(Int64), [4]]);
SELECT arrayLevenshteinDistance([1.5::Decimal32(1)], [1.5::Decimal64(2)]);
SELECT arrayLevenshteinDistance([toDateTime('2020-01-01 00:00:00', 'UTC')], [toDateTime64('2020-01-01 00:00:00', 3, 'UTC')]);
SELECT arrayLevenshteinDistance([toDate('2020-01-01')], [toDateTime('2020-01-01 00:00:00', 'UTC')]);
SELECT arrayLevenshteinDistance(materialize([1, 2, 3]), materialize([1, 2, 3]::Array(Int64)));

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
