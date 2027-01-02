-- `orderingEquals` compares geometries as they are stored: a ring that is stored without its closing point
-- and the same ring with it have different numbers of points, so they are not the same geometry.
-- The function closed the rings before the comparison and took them for the same.

SELECT nPoints([(0., 0.), (1., 0.), (1., 1.), (0., 1.)]::Ring), nPoints([(0., 0.), (1., 0.), (1., 1.), (0., 1.), (0., 0.)]::Ring);
SELECT orderingEquals([(0., 0.), (1., 0.), (1., 1.), (0., 1.)]::Ring, [(0., 0.), (1., 0.), (1., 1.), (0., 1.), (0., 0.)]::Ring);
SELECT orderingEquals([[(0., 0.), (1., 0.), (1., 1.), (0., 1.)]]::Polygon, [[(0., 0.), (1., 0.), (1., 1.), (0., 1.), (0., 0.)]]::Polygon);
SELECT orderingEquals([[[(0., 0.), (1., 0.), (1., 1.), (0., 1.)]]]::MultiPolygon, [[[(0., 0.), (1., 0.), (1., 1.), (0., 1.), (0., 0.)]]]::MultiPolygon);
SELECT orderingEquals([[(0., 0.), (1., 0.), (1., 1.), (0., 1.)]]::Polygon::Geometry, [[(0., 0.), (1., 0.), (1., 1.), (0., 1.), (0., 0.)]]::Polygon::Geometry);
SELECT orderingEquals('POLYGON((0 0,1 0,1 1,0 1))', 'POLYGON((0 0,1 0,1 1,0 1,0 0))');

-- A hole without its closing point.
SELECT orderingEquals(
    [[(0., 0.), (9., 0.), (9., 9.), (0., 9.), (0., 0.)], [(1., 1.), (1., 2.), (2., 2.)]]::Polygon,
    [[(0., 0.), (9., 0.), (9., 9.), (0., 9.), (0., 0.)], [(1., 1.), (1., 2.), (2., 2.), (1., 1.)]]::Polygon);

-- The same geometries are the same, closed or not, in columns as well.
SELECT orderingEquals([(0., 0.), (1., 0.), (1., 1.), (0., 1.)]::Ring, [(0., 0.), (1., 0.), (1., 1.), (0., 1.)]::Ring);
SELECT orderingEquals([(0., 0.), (1., 0.), (1., 1.), (0., 1.), (0., 0.)]::Ring, [(0., 0.), (1., 0.), (1., 1.), (0., 1.), (0., 0.)]::Ring);
SELECT number, nPoints(a), nPoints(b), orderingEquals(a, b), equalsCartesian(a, b)
FROM
(
    SELECT number,
        arrayMap(i -> (toFloat64(i), toFloat64(i * i)), range(3))::Ring AS a,
        arrayMap(i -> (toFloat64(i % 3), toFloat64((i % 3) * (i % 3))), range(3 + number % 2))::Ring AS b
    FROM numbers(4)
)
ORDER BY number;

-- A `Ring` is a polygon of one ring, and the order of the points matters.
SELECT orderingEquals([(0., 0.), (1., 0.), (1., 1.)]::Ring, [[(0., 0.), (1., 0.), (1., 1.)]]::Polygon);
SELECT orderingEquals([(0., 0.), (1., 0.), (1., 1.)]::Ring, [(1., 0.), (1., 1.), (0., 0.)]::Ring);

-- The equality of the sets of points does not depend on the closing point.
SELECT equalsCartesian([(0., 0.), (1., 0.), (1., 1.), (0., 1.)]::Ring, [(0., 0.), (1., 0.), (1., 1.), (0., 1.), (0., 0.)]::Ring);
