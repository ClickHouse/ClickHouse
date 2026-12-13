-- How a pair of linear geometries (LineString x LineString) is related segment by segment:
-- every way two segments can meet (apart, at an angle, at a shared start or end, in the interior
-- of the other one, overlapping in the same or in the opposite direction, and zero-length segments).
-- Expected behaviour: `geometryIntersectCartesian` is documented as true when the two geometries
-- "share any common point, line or area" (FunctionDocumentation in src/Functions/geometryIntersect.cpp),
-- and `polygonsEqualsCartesian` as true when the two geometries are equal, i.e. are the same set of
-- points (src/Functions/polygonsEquals.cpp). Every pair below is chosen so that the answer follows
-- from that definition alone: no shared point gives 0, any shared point or segment gives 1, and a
-- line is equal to the same line read backwards or cut into other segments.

SELECT '-- apart, but the extents of the segments overlap';
SELECT 'parallel diagonals', geometryIntersectCartesian([(0., 0.), (2., 2.)]::LineString, [(0., 1.), (1., 2.)]::LineString);

SELECT '-- one segment ends where the other one starts, or both start, or one starts inside';
SELECT 'ends meet in a V', geometryIntersectCartesian([(0., 0.), (1., 1.)]::LineString, [(1., 1.), (2., 0.)]::LineString);
SELECT 'both start at a point', geometryIntersectCartesian([(1., 1.), (2., 2.)]::LineString, [(1., 1.), (0., 2.)]::LineString);
SELECT 'starts inside the other', geometryIntersectCartesian([(0., 0.), (4., 0.)]::LineString, [(2., 0.), (2., 3.)]::LineString);

SELECT '-- one segment ends in the interior of the other one';
SELECT 'line end inside', geometryIntersectCartesian([(0., 2.), (1., 0.)]::LineString, [(0., 0.), (4., 0.)]::LineString);
SELECT 'second ends inside', geometryIntersectCartesian([(0., 0.), (4., 0.)]::LineString, [(1., 2.), (1., 0.), (3., 2.)]::LineString);
SELECT 'first ends inside', geometryIntersectCartesian([(1., 2.), (1., 0.), (3., 2.)]::LineString, [(0., 0.), (4., 0.)]::LineString);
SELECT 'second turns along', geometryIntersectCartesian([(0., 0.), (4., 0.)]::LineString, [(1., 2.), (1., 0.), (0.5, 0.)]::LineString);
SELECT 'first turns along', geometryIntersectCartesian([(1., 2.), (1., 0.), (0.5, 0.)]::LineString, [(0., 0.), (4., 0.)]::LineString);

SELECT '-- both segments end at the common point';
SELECT 'two line ends', geometryIntersectCartesian([(0., 0.), (2., 2.)]::LineString, [(0., 4.), (2., 2.)]::LineString);
SELECT 'two inner vertices', geometryIntersectCartesian([(0., 0.), (2., 2.), (4., 0.)]::LineString, [(0., 4.), (2., 2.), (4., 4.)]::LineString);

SELECT '-- segments that overlap and end together, the lines going apart there';
SELECT 'overlap then apart', geometryIntersectCartesian([(0., 0.), (2., 0.), (2., 2.)]::LineString, [(1., 0.), (2., 0.), (2., -2.)]::LineString);

SELECT '-- a line of zero length (its two points coincide) on another line';
SELECT 'at the start', geometryIntersectCartesian([(1., 1.), (4., 4.)]::LineString, [(1., 1.), (1., 1.)]::LineString);
SELECT 'at the end', geometryIntersectCartesian([(0., 0.), (4., 4.)]::LineString, [(4., 4.), (4., 4.)]::LineString);
SELECT 'at the start, reversed', geometryIntersectCartesian([(1., 1.), (1., 1.)]::LineString, [(1., 1.), (4., 4.)]::LineString);
SELECT 'at the end, reversed', geometryIntersectCartesian([(4., 4.), (4., 4.)]::LineString, [(0., 0.), (4., 4.)]::LineString);
SELECT 'in the interior', geometryIntersectCartesian([(2., 2.), (2., 2.)]::LineString, [(0., 0.), (4., 4.)]::LineString);
SELECT 'beside the line', geometryIntersectCartesian([(2., 3.), (2., 3.)]::LineString, [(0., 0.), (4., 4.)]::LineString);

SELECT '-- equal lines: the same set of points, written in other ways';
SELECT 'same line twice', polygonsEqualsCartesian([(0., 0.), (1., 1.), (2., 0.), (3., 1.)]::LineString, [(0., 0.), (1., 1.), (2., 0.), (3., 1.)]::LineString);
SELECT 'read backwards', polygonsEqualsCartesian([(0., 0.), (1., 1.), (2., 0.), (3., 1.)]::LineString, [(3., 1.), (2., 0.), (1., 1.), (0., 0.)]::LineString);
SELECT 'straight, other cuts', polygonsEqualsCartesian([(0., 0.), (1., 0.), (2., 0.), (3., 0.)]::LineString, [(0., 0.), (1.5, 0.), (3., 0.)]::LineString);
SELECT 'bent, other cuts', polygonsEqualsCartesian([(0., 0.), (2., 0.), (2., 2.)]::LineString, [(0., 0.), (1., 0.), (2., 0.), (2., 1.), (2., 2.)]::LineString);
SELECT 'bent, backwards', polygonsEqualsCartesian([(0., 0.), (2., 0.), (2., 2.)]::LineString, [(2., 2.), (2., 1.), (2., 0.), (1., 0.), (0., 0.)]::LineString);
SELECT 'one is shorter', polygonsEqualsCartesian([(0., 0.), (1., 1.), (2., 0.)]::LineString, [(0., 0.), (1., 1.)]::LineString);
