-- `geometryIntersectCartesian` on pairs of MultiLineStrings that are large enough for the
-- bounding-box partitioning in src/Common/Geometry/Partition.h to divide both collections
-- recursively instead of comparing every pair of segments: each argument holds at least 20
-- two-point parts, and the parts are placed so that the two collections are divided in
-- different ways -- every part of one side straddling the dividing line, one half of a side
-- lying apart from the other side while its other half crosses it, and so on.
-- Expected behaviour: `geometryIntersectCartesian` is documented as true when the two
-- geometries "share any common point, line or area" (FunctionDocumentation in
-- src/Functions/geometryIntersect.cpp). Every pair below follows from that definition alone:
-- horizontal lines at different heights never meet, and a vertical line whose x lies inside
-- a horizontal line and whose y range contains that line's height crosses it.

-- 20 horizontal lines at y = 0..19, x = 0..100, against the same lines shifted up by 0.5:
-- all 40 parts straddle the middle of the common box, and none of them meet.
WITH
    arrayMap(i -> [(0., toFloat64(i)), (100., toFloat64(i))], range(20)) AS wide_rows,
    arrayMap(i -> [(0., toFloat64(i) + 0.5), (100., toFloat64(i) + 0.5)], range(20)) AS wide_rows_shifted
SELECT 'parallel rows, both sides wide', geometryIntersectCartesian(wide_rows::MultiLineString, wide_rows_shifted::MultiLineString);

-- The same 20 wide rows against 20 verticals at x = 1..20 plus 20 verticals at x = 61..80,
-- all spanning y = -1..25: the second side falls into two halves, both of which cross the rows.
WITH
    arrayMap(i -> [(0., toFloat64(i)), (100., toFloat64(i))], range(20)) AS wide_rows,
    arrayMap(i -> [(toFloat64(i) + 1., -1.), (toFloat64(i) + 1., 25.)], range(20)) AS left_crossing,
    arrayMap(i -> [(toFloat64(i) + 61., -1.), (toFloat64(i) + 61., 25.)], range(20)) AS right_crossing
SELECT 'wide rows vs crossing verticals on both sides', geometryIntersectCartesian(wide_rows::MultiLineString, arrayConcat(left_crossing, right_crossing)::MultiLineString);

-- The same, but only 12 verticals per half and the left ones lifted to y = 30..40, above the
-- rows: the halves of the second side are too small to be divided again.
WITH
    arrayMap(i -> [(0., toFloat64(i)), (100., toFloat64(i))], range(20)) AS wide_rows,
    arrayMap(i -> [(toFloat64(i) + 1., 30.), (toFloat64(i) + 1., 40.)], range(12)) AS left_above,
    arrayMap(i -> [(toFloat64(i) + 61., -1.), (toFloat64(i) + 61., 25.)], range(12)) AS right_crossing
SELECT 'wide rows vs 12 verticals above and 12 crossing', geometryIntersectCartesian(wide_rows::MultiLineString, arrayConcat(left_above, right_crossing)::MultiLineString);

-- The crossing verticals of the second statement as the first argument instead.
WITH
    arrayMap(i -> [(0., toFloat64(i)), (100., toFloat64(i))], range(20)) AS wide_rows,
    arrayMap(i -> [(toFloat64(i) + 1., -1.), (toFloat64(i) + 1., 25.)], range(20)) AS left_crossing,
    arrayMap(i -> [(toFloat64(i) + 61., -1.), (toFloat64(i) + 61., 25.)], range(20)) AS right_crossing
SELECT 'crossing verticals on both sides vs wide rows', geometryIntersectCartesian(arrayConcat(left_crossing, right_crossing)::MultiLineString, wide_rows::MultiLineString);

-- Neither side is wide: 20 verticals above the rows at x = 1..20 and 20 crossing verticals at
-- x = 61..80 against 20 rows of x = 0..40 and 20 rows of x = 60..100. Only the right halves
-- of the two sides meet, in the point (61, 0).
WITH
    arrayMap(i -> [(toFloat64(i) + 1., 30.), (toFloat64(i) + 1., 40.)], range(20)) AS left_above,
    arrayMap(i -> [(toFloat64(i) + 61., -1.), (toFloat64(i) + 61., 25.)], range(20)) AS right_crossing,
    arrayMap(i -> [(0., toFloat64(i)), (40., toFloat64(i))], range(20)) AS left_rows,
    arrayMap(i -> [(60., toFloat64(i)), (100., toFloat64(i))], range(20)) AS right_rows
SELECT 'verticals above and crossing vs split rows', geometryIntersectCartesian(arrayConcat(left_above, right_crossing)::MultiLineString, arrayConcat(left_rows, right_rows)::MultiLineString);

-- 20 wide rows against 20 verticals above them and 20 crossing verticals: the left half of the
-- second side shares nothing with the rows, the right half crosses them.
WITH
    arrayMap(i -> [(0., toFloat64(i)), (100., toFloat64(i))], range(20)) AS wide_rows,
    arrayMap(i -> [(toFloat64(i) + 1., 30.), (toFloat64(i) + 1., 40.)], range(20)) AS left_above,
    arrayMap(i -> [(toFloat64(i) + 61., -1.), (toFloat64(i) + 61., 25.)], range(20)) AS right_crossing
SELECT 'wide rows vs verticals above and crossing', geometryIntersectCartesian(wide_rows::MultiLineString, arrayConcat(left_above, right_crossing)::MultiLineString);

-- The same two collections the other way round.
WITH
    arrayMap(i -> [(0., toFloat64(i)), (100., toFloat64(i))], range(20)) AS wide_rows,
    arrayMap(i -> [(toFloat64(i) + 1., 30.), (toFloat64(i) + 1., 40.)], range(20)) AS left_above,
    arrayMap(i -> [(toFloat64(i) + 61., -1.), (toFloat64(i) + 61., 25.)], range(20)) AS right_crossing
SELECT 'verticals above and crossing vs wide rows', geometryIntersectCartesian(arrayConcat(left_above, right_crossing)::MultiLineString, wide_rows::MultiLineString);
