-- An element of type `Tuple` or `Array` is not in the intersection when the cast to the common element type
-- changes a value in it, as for a scalar element: the changed value can coincide with an element that is really there.

SELECT arrayIntersect([(300, 1), (2, 2)], [(44, 1), (2, 2)]);
SELECT arrayIntersect([(44, 1), (2, 2)], [(300, 1), (2, 2)]);
SELECT arrayIntersect([(300, 3), (3, 300), (3, 3)], [(44, 3), (3, 44), (3, 3)]);
SELECT arrayIntersect([(-1, 'a'), (2, 'b')], [(toUInt8(255), 'a'), (toUInt8(2), 'b')]);
SELECT arrayIntersect([[300], [2]], [[44], [2]]);
SELECT arrayIntersect([[300, 2], [2]], [[44, 2], [2]]);
SELECT arrayIntersect([[2, 300], [3, 3]], [[2, 44], [3, 3]]);
SELECT arrayIntersect([[]::Array(UInt16), [300]], [[]::Array(UInt8), [44]]);
SELECT arrayIntersect([((300, 1), 'a'), ((2, 2), 'b')], [((44, 1), 'a'), ((2, 2), 'b')]);
SELECT arrayIntersect([[(300, 1)], [(2, 2)]], [[(44, 1)], [(2, 2)]]);
SELECT arrayIntersect([(toDateTime('2025-01-01 12:00:00', 'UTC'), 1), (toDateTime('2025-01-02 00:00:00', 'UTC'), 2)], [(toDate('2025-01-01'), 1), (toDate('2025-01-02'), 2)]);
SELECT arrayIntersect([(toDateTime64('2025-01-01 12:00:00.123', 3, 'UTC'), 1), (toDateTime64('2025-01-02 00:00:00', 3, 'UTC'), 2)], [(toDate('2025-01-01'), 1), (toDate('2025-01-02'), 2)]);
-- `Bool` and `UInt8` are equal types, but the cast of the tuple turns 2 into `true`, also in a `Map` or `JSON` component
WITH [(true, toUInt8(0))] AS a, [(toUInt8(2), toUInt16(0))] AS b SELECT arrayIntersect(a, b), arrayIntersect(b, a), arrayJaccardIndex(a, b);
SELECT arrayIntersect([(true, toUInt8(0))], [(toNullable(toUInt8(2)), toUInt16(0))]), arrayIntersect([([true], toUInt8(0))], [([toUInt8(2)], toUInt16(0))]);
WITH [(map('k', true), toUInt8(0))] AS a, [(map('k', toUInt8(2)), toUInt16(0))] AS b SELECT arrayIntersect(a, b), arrayIntersect(b, a), arrayJaccardIndex(a, b);
SELECT arrayIntersect([(map(true, 1), toUInt8(0)), (map(false, 1), toUInt8(1))], [(map(toUInt8(2), 1), toUInt16(0)), (map(toUInt8(0), 1), toUInt16(1))]), arrayIntersect([([map('k', true)], toUInt8(0))], [([map('k', toUInt8(2))], toUInt16(0))]);
WITH [('{"a":true}'::JSON(a Bool), toUInt8(0))] AS a, [('{"a":2}'::JSON(a UInt8), toUInt16(0))] AS b SELECT arrayIntersect(a, b), arrayIntersect(b, a), arrayJaccardIndex(a, b);
SELECT arrayIntersect([CAST('{"a":true,"x":1}' AS Nullable(JSON(a Bool)))], ['{"a":2,"x":1}'::JSON(a UInt8)]), arrayIntersect([CAST('{"a":true,"x":1}' AS Nullable(JSON(a Bool)))], ['{"a":1,"x":1}'::JSON(a UInt8)]);

SELECT arrayIntersect(CAST([(300, 1), (5, 2)] AS Array(Tuple(UInt16, UInt8))), CAST([(44, 1), (5, 2)] AS Array(Tuple(Nullable(UInt8), UInt8))));
SELECT arrayIntersect(CAST([(300, 1), (2, 2)] AS Array(Nullable(Tuple(UInt16, UInt8)))), CAST([(44, 1), (2, 2)] AS Array(Nullable(Tuple(UInt8, UInt8)))));
SELECT arrayIntersect([[toNullable(toUInt16(300))], [7]], CAST([[44], [7]] AS Array(Array(Nullable(UInt8)))));
-- a NULL is a member whatever value is stored under it (here 300, which does not fit)
SELECT arrayIntersect([tuple(nullIf(materialize(toUInt16(300)), 300), 1), (7, 2)], CAST([(NULL, 1), (7, 2)] AS Array(Tuple(Nullable(UInt8), UInt8))));
SELECT arrayIntersect([[nullIf(materialize(toUInt16(300)), 300)], [7]], CAST([[NULL], [7]] AS Array(Array(Nullable(UInt8)))));
-- the cast empties the array stored under a NULL
WITH [nullIf(materialize(tuple([toUInt16(300)])), tuple([toUInt16(300)])), tuple([toUInt16(300)]), tuple([toUInt16(7)])] AS a SELECT arrayIntersect(a, [NULL, tuple([toUInt8(44)]), tuple([toUInt8(7)])]);
WITH [tuple(nullIf(materialize(tuple([toUInt16(300)])), tuple([toUInt16(300)])), 1), tuple(tuple([toUInt16(300)]), 2), tuple(tuple([toUInt16(7)]), 3)] AS a SELECT arrayIntersect(a, [tuple(NULL, 1), tuple(tuple([toUInt8(44)]), 2), tuple(tuple([toUInt8(7)]), 3)]);

-- the result keeps the order of the first array, which is longer, then shorter than the second one
SELECT arrayIntersect(CAST([(257, 0), (2, 0), (1, 0)] AS Array(Tuple(UInt16, UInt8))), CAST([(1, 0), (2, 0)] AS Array(Tuple(UInt8, UInt8))));
SELECT arrayIntersect(CAST([(257, 0), (3, 0), (1, 0)] AS Array(Tuple(UInt16, UInt8))), CAST([(1, 0), (2, 0), (3, 0), (4, 0), (5, 0)] AS Array(Tuple(UInt8, UInt8))));

SELECT arrayIntersect(a, b) FROM values('a Array(Tuple(UInt16, UInt8)), b Array(Tuple(UInt8, UInt8))', ([(300, 1), (2, 2)], [(44, 1), (2, 2)]), ([(256, 0)], [(0, 0)]), ([(5, 5)], [(5, 5)]));
SELECT arrayIntersect([(300, 1), (2, 2)], [(44, 1), (2, 2)], [(44, 1), (2, 2), (3, 3)]);
SELECT arrayIntersect([(map(1, 2), 300), (map(1, 2), 2)], [(map(1, 2), toUInt8(44)), (map(1, 2), toUInt8(2))]);
SELECT arrayIntersect([(toLowCardinality('a'), 300), (toLowCardinality('b'), 2)], [('a', toUInt8(44)), ('b', toUInt8(2))]);
SELECT round(arrayJaccardIndex([(300, 1), (2, 2)], [(44, 1), (2, 2)]), 2);

-- unchanged: a cast to a narrower floating-point type rounds, and the rounded value is a member
SELECT arrayIntersect([(0.2, 1)], CAST([(0.2, 1)] AS Array(Tuple(Float32, UInt8))));
-- unchanged: union and symmetric difference do not narrow
SELECT arraySort(arrayUnion([(300, 1)], [(toUInt8(44), 1)])), arraySort(arraySymmetricDifference([(300, 1), (2, 2)], [(toUInt8(44), 1), (toUInt8(2), 2)]));
WITH [nullIf(materialize(tuple([toUInt8(3)])), tuple([toUInt8(3)])), tuple([toUInt8(7)])] AS b SELECT arraySort(arrayUnion([tuple([toUInt16(300)])], b)), arraySort(arraySymmetricDifference([tuple([toUInt16(300)])], b));
SELECT arraySort(arrayUnion([(1, NULL)], [('a'::Dynamic, 1)])), arraySort(arraySymmetricDifference([(toNullable(1), 2)], [('a'::Dynamic, 2)]));
SELECT n, arraySort(arrayUnion(n, [('a'::Dynamic, 1)])) FROM values('n Array(Tuple(Nullable(UInt8), UInt8))', [], [(1, 1), (NULL, 1)], [(NULL, 1)]) ORDER BY n;
-- unchanged: the widening cast saturates this DateTime64, and union and symmetric difference keep the saturated element
SELECT arrayUnion([tuple(toDateTime64('2299-01-01 00:00:00', 0, 'UTC'))], CAST([] AS Array(Tuple(DateTime64(9, 'UTC'))))), arraySymmetricDifference([[toDateTime64('2299-01-01 00:00:00', 0, 'UTC')]], CAST([] AS Array(Array(DateTime64(9, 'UTC')))));
-- the common type of `Bool` and `UInt8` in a `JSON` element is `UInt8`, so union and symmetric difference keep the 2
SELECT arraySort(arrayUnion([CAST('{"a":true,"x":1}' AS Nullable(JSON(a Bool)))], ['{"a":2,"x":2}'::JSON(a UInt8)])), arraySort(arraySymmetricDifference([CAST('{"a":true,"x":1}' AS Nullable(JSON(a Bool)))], ['{"a":2,"x":2}'::JSON(a UInt8)]));
