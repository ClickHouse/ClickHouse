-- The distance to a geometry without points is not defined: it is an error of the arguments
-- (it used to be an exception of the geometry library that nobody caught, reported as `STD_EXCEPTION`).

SELECT polygonsDistanceCartesian([]::Polygon, [[(0., 0.), (1., 0.), (1., 1.), (0., 0.)]]::Polygon); -- { serverError BAD_ARGUMENTS }
SELECT polygonsDistanceCartesian([[(0., 0.), (1., 0.), (1., 1.), (0., 0.)]]::Polygon, [[]]::Polygon); -- { serverError BAD_ARGUMENTS }
SELECT polygonsDistanceCartesian([[]]::Polygon, [[[]]]::MultiPolygon); -- { serverError BAD_ARGUMENTS }
SELECT polygonsDistanceSpherical([]::Ring, [(0., 0.), (1., 0.), (1., 1.)]::Ring); -- { serverError BAD_ARGUMENTS }
SELECT polygonsDistanceCartesian([]::LineString, [(0., 0.), (1., 0.), (1., 1.)]::Ring); -- { serverError BAD_ARGUMENTS }

-- A geometry that has an empty part and a part with points is not empty.
SELECT polygonsDistanceCartesian([[], [(5., 0.), (6., 0.), (6., 1.), (5., 0.)]]::Polygon, [[(0., 0.), (1., 0.), (1., 1.), (0., 0.)]]::Polygon);
