-- https://github.com/ClickHouse/ClickHouse/issues/137216

SELECT
    arrayLevenshteinDistance([toDecimal32(1, 1)], [toDecimal32(1, 2)]),
    arrayLevenshteinDistanceWeighted([toDecimal32(1, 1)], [toDecimal32(1, 2)], [1], [1]),
    arraySimilarity([toDecimal32(1, 1)], [toDecimal32(1, 2)], [1], [1]);

SELECT
    arrayLevenshteinDistance([toDecimal32(1, 1)], [toDecimal32('0.1', 2)]),
    arrayLevenshteinDistanceWeighted([toDecimal32(1, 1)], [toDecimal32('0.1', 2)], [1], [1]),
    arraySimilarity([toDecimal32(1, 1)], [toDecimal32('0.1', 2)], [1], [1]);

SELECT
    arrayLevenshteinDistance([toDecimal64(1, 1), toDecimal64(2, 1)], [toDecimal64(2, 3), toDecimal64(1, 3)]),
    arrayLevenshteinDistance([toDecimal128(1, 1), toDecimal128(2, 1)], [toDecimal128(1, 20), toDecimal128(3, 20)]),
    arrayLevenshteinDistance([toDecimal256(1, 1), toDecimal256(2, 1)], [toDecimal256(1, 40), toDecimal256(2, 40)]);

SELECT
    arrayLevenshteinDistanceWeighted([toDecimal64(1, 1), toDecimal64(2, 1)], [toDecimal64(2, 3)], [1, 2], [3]),
    arrayLevenshteinDistanceWeighted([toDecimal128(1, 1)], [toDecimal128('0.1', 2)], [1.5], [2.5]),
    arraySimilarity([toDecimal256(1, 1), toDecimal256(2, 1)], [toDecimal256(1, 40)], [1, 1], [1]);

SELECT
    arrayLevenshteinDistance(
        [toDateTime64('2026-01-01 00:00:00', 1, 'UTC')],
        [toDateTime64('2026-01-01 00:00:00', 2, 'UTC')]),
    arrayLevenshteinDistanceWeighted(
        [toDateTime64('2026-01-01 00:00:00', 1, 'UTC')],
        [toDateTime64('2026-01-01 00:00:00', 2, 'UTC')], [1], [1]),
    arraySimilarity(
        [toDateTime64('2026-01-01 00:00:00', 1, 'UTC')],
        [toDateTime64('2026-01-01 00:00:00.1', 2, 'UTC')], [1], [1]);

SELECT
    arrayLevenshteinDistance(materialize([toDecimal32(1, 1)]), [toDecimal32(1, 2)]),
    arrayLevenshteinDistance([toDecimal32(1, 1)], materialize([toDecimal32('0.1', 2)])),
    arrayLevenshteinDistanceWeighted(materialize([toDecimal32(1, 1)]), materialize([toDecimal32(1, 2)]), [1], [1]);

SELECT
    arrayLevenshteinDistance([toDecimal32(1, 2)], [toDecimal32(1, 2)]),
    arrayLevenshteinDistanceWeighted([toDecimal32(1, 2)], [toDecimal32(2, 2)], [1], [1]),
    arraySimilarity([toDecimal32(1, 2)], [toDecimal32(1, 2)], [1], [1]);

SELECT arrayLevenshteinDistance(a, b), arrayLevenshteinDistanceWeighted(a, b, [1], [1])
FROM (SELECT [toDecimal32(number, 1)] AS a, [toDecimal32(number, 2)] AS b FROM numbers(3));

SELECT arrayLevenshteinDistance([toDecimal32(999999999, 0)], [toDecimal32(1, 1)]);
SELECT arrayLevenshteinDistance([toDateTime64('2290-01-01', 0, 'UTC')], [toDateTime64('2200-01-01', 9, 'UTC')]);
SELECT arrayLevenshteinDistanceWeighted([toDecimal32(999999999, 0)], [toDecimal32(1, 1)], [1], [1]);

SELECT
    arrayLevenshteinDistance(arrayMap(x -> toDecimal32(x, 0), range(1000001)), CAST([], 'Array(Decimal(9, 1))')),
    arrayLevenshteinDistanceWeighted(arrayMap(x -> toDecimal32(x, 0), range(1000001)), CAST([], 'Array(Decimal(9, 1))'), arrayMap(x -> 1, range(1000001)), CAST([], 'Array(UInt8)')),
    arraySimilarity(arrayMap(x -> toDecimal32(x, 0), range(1000001)), CAST([], 'Array(Decimal(9, 1))'), arrayMap(x -> 1, range(1000001)), CAST([], 'Array(UInt8)'));
