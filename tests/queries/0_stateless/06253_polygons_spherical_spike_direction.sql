-- A spike of a ring is a part that goes out and comes back along itself. It has no area, so the overlay drops it:
-- `appendNoSpikes` keeps only the vertices before which the path does not turn back
-- (src/Common/Geometry/Traverse.cpp:1030-1053). A path turns back when `DirectionCode` is not 1
-- (src/Common/Geometry/TraverseStrategies.h:17-19); on the sphere that decision is taken by the coordinate that
-- changes more, with a pole of the ring as a special case (src/Common/Geometry/SphericalTraverseStrategies.h:20-22).
-- The union of a ring that has a spike is therefore the union of the same ring without the spike, and the tip of the
-- spike is not a vertex of the result.

-- The tip of the spike is the north pole, on the meridian edge of the first polygon.
WITH [[(0., 0.), (40., 0.), (40., 60.), (0., 60.), (0., 90.), (0., 60.), (0., 0.)]] AS spiked,
     [[(0., 0.), (40., 0.), (40., 60.), (0., 60.), (0., 0.)]] AS plain,
     [[(20., 30.), (60., 30.), (60., 50.), (20., 50.), (20., 30.)]] AS other
SELECT
    length(polygonsUnionSpherical(spiked, other)) AS polygons,
    arrayExists(point -> (abs(point.2) = 90), polygonsUnionSpherical(spiked, other)[1][1]) AS keeps_the_tip,
    polygonsUnionSpherical(spiked, other) = polygonsUnionSpherical(plain, other) AS same_as_without_the_spike,
    arrayMap(point -> (round(point.1, 6), round(point.2, 6)), polygonsUnionSpherical(spiked, other)[1][1]) AS ring;

-- The tip of the spike is on the equator, east of the first polygon.
WITH [[(0., 0.), (30., 0.), (40., 0.), (30., 0.), (30., 30.), (0., 0.)]] AS spiked,
     [[(0., 0.), (30., 0.), (30., 30.), (0., 0.)]] AS plain,
     [[(10., -5.), (20., -5.), (20., 5.), (10., 5.), (10., -5.)]] AS other
SELECT
    length(polygonsUnionSpherical(spiked, other)) AS polygons,
    arrayExists(point -> (point.1 > 30), polygonsUnionSpherical(spiked, other)[1][1]) AS keeps_the_tip,
    polygonsUnionSpherical(spiked, other) = polygonsUnionSpherical(plain, other) AS same_as_without_the_spike,
    arrayMap(point -> (round(point.1, 6), round(point.2, 6)), polygonsUnionSpherical(spiked, other)[1][1]) AS ring;
