-- The states of the geo aggregate functions keep subnormal coordinates exactly and can be read back.

SELECT finalizeAggregation(CAST(CAST(groupConvexHullState((1e-310, 0.)::Point) AS String) AS AggregateFunction(groupConvexHull, Point)));

SELECT finalizeAggregation(CAST(CAST(groupPolygonUnionState([[(0., 0.), (1e-310, 0.), (1e-310, 1e-310), (0., 0.)]]::Polygon) AS String) AS AggregateFunction(groupPolygonUnion, Polygon)))
    = groupPolygonUnion([[(0., 0.), (1e-310, 0.), (1e-310, 1e-310), (0., 0.)]]::Polygon);

SELECT finalizeAggregation(CAST(CAST(groupPolygonIntersectionState([[(0., 0.), (1e-310, 0.), (1e-310, 1e-310), (0., 0.)]]::Polygon) AS String) AS AggregateFunction(groupPolygonIntersection, Polygon)))
    = groupPolygonIntersection([[(0., 0.), (1e-310, 0.), (1e-310, 1e-310), (0., 0.)]]::Polygon);

-- A corrupted state is rejected.
SELECT finalizeAggregation(CAST(unhex('0101FFFFFFFFFFFFFFFFFF01') AS AggregateFunction(groupConvexHull, Point))); -- { serverError INCORRECT_DATA }
SELECT finalizeAggregation(CAST(unhex('0101010000000000000000000000000000F87F00') AS AggregateFunction(groupConvexHull, Point))); -- { serverError INCORRECT_DATA }
