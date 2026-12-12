-- The perimeter of a polygon is the length of its boundary, and the boundary of a ring that is stored without
-- its closing point has the segment from its last point to its first one. `perimeterCartesian` and
-- `perimeterSpherical` did not count that segment: a rectangle of 4 by 3 had the perimeter 11.

SELECT perimeterCartesian([(0., 0.), (4., 0.), (4., 3.), (0., 3.)]::Ring), perimeterCartesian([(0., 0.), (4., 0.), (4., 3.), (0., 3.), (0., 0.)]::Ring);
SELECT ST_Perimeter([[(0., 0.), (4., 0.), (4., 3.), (0., 3.)], [(1., 1.), (1., 2.), (2., 2.), (2., 1.)]]::Polygon),
    ST_Perimeter([[(0., 0.), (4., 0.), (4., 3.), (0., 3.), (0., 0.)], [(1., 1.), (1., 2.), (2., 2.), (2., 1.), (1., 1.)]]::Polygon);
SELECT perimeterCartesian([[[(0., 0.), (4., 0.), (4., 3.), (0., 3.)]], [[(10., 0.), (11., 0.), (11., 1.)]]]::MultiPolygon);
SELECT perimeterCartesian([[(0., 0.), (4., 0.), (4., 3.), (0., 3.)]]::Polygon::Geometry);
SELECT perimeterCartesian('POLYGON((0 0,4 0,4 3,0 3))');

-- On the sphere and on the spheroid.
SELECT perimeterSpherical([(0., 0.), (4., 0.), (4., 3.), (0., 3.)]::Ring) = perimeterSpherical([(0., 0.), (4., 0.), (4., 3.), (0., 3.), (0., 0.)]::Ring),
    round(perimeterSpherical([(0., 0.), (4., 0.), (4., 3.), (0., 3.)]::Ring), 6);
SELECT perimeterSpheroid([(0., 0.), (4., 0.), (4., 3.), (0., 3.)]::Ring) = perimeterSpheroid([(0., 0.), (4., 0.), (4., 3.), (0., 3.), (0., 0.)]::Ring);

-- A line is not closed: its perimeter is its length. A ring of two points has no closing segment.
SELECT perimeterCartesian([(0., 0.), (4., 0.), (4., 3.), (0., 3.)]::LineString), perimeterCartesian([(0., 0.), (4., 0.)]::Ring);

-- The length of a `Ring` is the length of the line through its points, as they are stored.
SELECT lengthCartesian([(0., 0.), (4., 0.), (4., 3.), (0., 3.)]::Ring), lengthCartesian([(0., 0.), (4., 0.), (4., 3.), (0., 3.), (0., 0.)]::Ring);

-- The area did not depend on the closing point.
SELECT areaCartesian([(0., 0.), (4., 0.), (4., 3.), (0., 3.)]::Ring), areaCartesian([(0., 0.), (4., 0.), (4., 3.), (0., 3.), (0., 0.)]::Ring);
