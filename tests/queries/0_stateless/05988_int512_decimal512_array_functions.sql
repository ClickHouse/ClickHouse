-- Array functions with elements of the 512-bit types.
-- The values are above the range of the 256-bit types, so that a conversion to a narrower type would be noticed.

DROP TABLE IF EXISTS t_wide_arrays;
CREATE TABLE t_wide_arrays (id UInt8, i Array(Int512), u Array(UInt512), d Array(Decimal(153, 3))) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_wide_arrays VALUES
    (1, ['-100000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000001', '2', '3'],
        ['200000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000002', '5', '6'],
        ['1.5', '300000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000003.125']),
    (2, ['3', '4'], ['6', '7', '7'], ['2.5', '1.5']),
    (3, [], [], []);

SELECT '-- sets';
SELECT id, arraySort(arrayIntersect(i, [toInt512(3), toInt512('-100000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000001')])),
    arraySort(arrayIntersect(u, u)), arrayIntersect(d, [toDecimal512('1.5', 3)]), toTypeName(arrayIntersect(i, i))
FROM t_wide_arrays ORDER BY id;
SELECT id, arraySort(arrayUnion(i, [toInt512(9)])), arraySort(arraySymmetricDifference(u, [toUInt512(6)])), arrayDistinct(u), arrayUniq(u), arrayCompact(u), arrayEnumerateUniq(u)
FROM t_wide_arrays ORDER BY id;

SELECT '-- search';
SELECT id, has(i, toInt512(3)), has(i, 3), indexOf(u, toUInt512('200000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000002')), countEqual(u, toUInt512(7)),
    hasAll(i, [toInt512(3)]), hasAll(i, [toUInt8(3)]), hasAny(u, [toUInt512(7), toUInt512(1)]), hasAny(i, [toInt8(-1)]), hasAll(d, [toDecimal512('1.5', 3)]),
    hasSubstr(i, [toInt512(2), toInt512(3)]), startsWith(u, [toUInt512(6), toUInt512(7)]), endsWith(i, [toInt512(4)])
FROM t_wide_arrays ORDER BY id;
SELECT hasAll([toInt512(1), 2, 3], [toInt512(3), 1]), hasAll([toInt512(1)], [toInt512(2)]), hasAny([toUInt512(1)], [toUInt64(1)]), hasAny([toDecimal512('1.5', 3)], [toDecimal512('1.50', 2)]);
-- As with the 256-bit integers, there is no common type for the arrays of signed and unsigned ones.
SELECT hasAny([toInt512(-1)], [toUInt512(1)]); -- { serverError NO_COMMON_TYPE }

SELECT '-- slices';
SELECT id, arrayConcat(i, [toInt512(-9)]), toTypeName(arrayConcat(i, i)), arraySlice(u, 2, 2), arrayResize(i, 3, toInt512(-9)), arrayPushBack(d, toDecimal512('0.001', 3)), arrayPopFront(u), arrayReverse(i)
FROM t_wide_arrays ORDER BY id;
SELECT arrayConcat([toInt512(1)], [toUInt8(2)]) AS c, toTypeName(c), arrayPushFront([toUInt512(2)], toUInt512(1)), arrayElement([toInt512(7), toInt512(8)], 2), [toDecimal512('1.5', 3), toDecimal512('2.5', 3)][-1];

SELECT '-- aggregates over elements';
SELECT id, arrayMin(i), arrayMax(u), arraySum(d), arrayProduct(arrayResize(u, 2, toUInt512(1))), arrayDifference(arraySlice(i, 2)), arrayCumSum(u), arraySort(d), arrayReverseSort(i)
FROM t_wide_arrays WHERE id < 3 ORDER BY id;

SELECT '-- Nullable elements';
SELECT arrayCompact([toNullable(toInt512(1)), toInt512(1), NULL, NULL, toInt512(2), toInt512(2), toInt512(-1)]),
    arrayCompact(materialize([toNullable(toUInt512(7)), toUInt512(7), NULL, toUInt512(8)])), arrayCompact([toNullable(toDecimal512('1.5', 3)), toDecimal512('1.50', 3), NULL]);

DROP TABLE t_wide_arrays;
