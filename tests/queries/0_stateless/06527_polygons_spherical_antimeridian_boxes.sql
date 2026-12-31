-- Spherical polygons whose rings touch or cross the antimeridian.
--
-- `polygonsIntersectSpherical` and `polygonsWithinSpherical` return the boolean documented in
-- docs/reference/functions/regular-functions/geo/polygon.mdx: "Returns true if the two polygons
-- intersect (share any common area or boundary)" and "Returns true if polygon_1 is within
-- polygon_2". Before two sections of the rings are intersected, their spherical bounding boxes
-- are compared, and that comparison has a fast path for boxes that stay away from the
-- antimeridian and from each other. The rings below reach the antimeridian or cross it, so the
-- fast path cannot decide and the general comparison of the longitudes has to.
--
-- Every pair is asked in both argument orders, because which ring ends up as the first box of a
-- pair is not part of the contract of the functions.

-- Two boxes 0.6 degrees wide, one on each side of the antimeridian, with a gap of 2.8 degrees
-- between them: disjoint, so they do not intersect.
SELECT 'east of 178 vs west of -178',
    polygonsIntersectSpherical([[(178., 0.), (178.6, 0.), (178.6, 1.), (178., 1.), (178., 0.)]],
                               [[(-178.6, 0.), (-178., 0.), (-178., 1.), (-178.6, 1.), (-178.6, 0.)]]);

SELECT 'west of -178 vs east of 178',
    polygonsIntersectSpherical([[(-178.6, 0.), (-178., 0.), (-178., 1.), (-178.6, 1.), (-178.6, 0.)]],
                               [[(178., 0.), (178.6, 0.), (178.6, 1.), (178., 1.), (178., 0.)]]);

-- A ring that reaches the eastern edge, against a ring at the prime meridian: 169 degrees of gap
-- going west and 180.5 going east, so they are disjoint either way.
SELECT '170..179.5 vs 0..1',
    polygonsIntersectSpherical([[(170., 0.), (179.5, 0.), (179.5, 1.), (170., 1.), (170., 0.)]],
                               [[(0., 0.), (1., 0.), (1., 1.), (0., 1.), (0., 0.)]]);

SELECT '0..1 vs 170..179.5',
    polygonsIntersectSpherical([[(0., 0.), (1., 0.), (1., 1.), (0., 1.), (0., 0.)]],
                               [[(170., 0.), (179.5, 0.), (179.5, 1.), (170., 1.), (170., 0.)]]);

-- The same on the western edge.
SELECT '-179.5..-170 vs 0..1',
    polygonsIntersectSpherical([[(-179.5, 0.), (-170., 0.), (-170., 1.), (-179.5, 1.), (-179.5, 0.)]],
                               [[(0., 0.), (1., 0.), (1., 1.), (0., 1.), (0., 0.)]]);

SELECT '0..1 vs -179.5..-170',
    polygonsIntersectSpherical([[(0., 0.), (1., 0.), (1., 1.), (0., 1.), (0., 0.)]],
                               [[(-179.5, 0.), (-170., 0.), (-170., 1.), (-179.5, 1.), (-179.5, 0.)]]);

-- A ring from 179 east to 179 west, 2 degrees wide across the antimeridian, holds a ring from
-- 179.5 east to 179.5 west that is 1 degree wide and 0.6 degrees tall: the smaller one is
-- strictly inside the larger one, so they intersect and the smaller one is within the larger one.
SELECT '179..-179 contains 179.5..-179.5',
    polygonsIntersectSpherical([[(179., 0.), (-179., 0.), (-179., 1.), (179., 1.), (179., 0.)]],
                               [[(179.5, 0.2), (-179.5, 0.2), (-179.5, 0.8), (179.5, 0.8), (179.5, 0.2)]]);

SELECT '179.5..-179.5 within 179..-179',
    polygonsWithinSpherical([[(179.5, 0.2), (-179.5, 0.2), (-179.5, 0.8), (179.5, 0.8), (179.5, 0.2)]],
                            [[(179., 0.), (-179., 0.), (-179., 1.), (179., 1.), (179., 0.)]]);

-- The same crossing ring against a ring 8 degrees to its west: disjoint.
SELECT '179..-179 vs 170..171',
    polygonsIntersectSpherical([[(179., 0.), (-179., 0.), (-179., 1.), (179., 1.), (179., 0.)]],
                               [[(170., 0.), (171., 0.), (171., 1.), (170., 1.), (170., 0.)]]);

-- The cases above are decided by containment or by a gap. These two are decided by the crossing
-- of the boundaries only: a band from 178 east to 178 west (longitudes 178..182, latitudes
-- 0.4..0.6) and a strip from 179.8 east to 179.8 west (longitudes 179.8..180.2, latitudes 0..1)
-- make a plus over the antimeridian. Every vertex of the band is at longitude 178 or 182, outside
-- the longitudes of the strip, and every vertex of the strip is at latitude 0 or 1, outside the
-- latitudes of the band, so no point of either ring lies inside the other polygon and the common
-- area is found only through the four points where the two boundaries cross. If the pair of
-- sections that holds those crossings were dropped as disjoint, the answer would become 0.
SELECT 'band 178..-178 crosses strip 179.8..-179.8',
    polygonsIntersectSpherical([[(178., 0.4), (-178., 0.4), (-178., 0.6), (178., 0.6), (178., 0.4)]],
                               [[(179.8, 0.), (-179.8, 0.), (-179.8, 1.), (179.8, 1.), (179.8, 0.)]]);

SELECT 'strip 179.8..-179.8 crosses band 178..-178',
    polygonsIntersectSpherical([[(179.8, 0.), (-179.8, 0.), (-179.8, 1.), (179.8, 1.), (179.8, 0.)]],
                               [[(178., 0.4), (-178., 0.4), (-178., 0.6), (178., 0.6), (178., 0.4)]]);

-- Neither ring of that plus contains the other one.
SELECT 'band within strip',
    polygonsWithinSpherical([[(178., 0.4), (-178., 0.4), (-178., 0.6), (178., 0.6), (178., 0.4)]],
                            [[(179.8, 0.), (-179.8, 0.), (-179.8, 1.), (179.8, 1.), (179.8, 0.)]]);

-- The same band against a strip of the same height moved to 175..176: the latitudes still overlap,
-- so only the longitudes separate the two rings, and the boundaries do not cross.
SELECT 'band 178..-178 vs strip 175..176',
    polygonsIntersectSpherical([[(178., 0.4), (-178., 0.4), (-178., 0.6), (178., 0.6), (178., 0.4)]],
                               [[(175., 0.), (176., 0.), (176., 1.), (175., 1.), (175., 0.)]]);

SELECT 'strip 175..176 vs band 178..-178',
    polygonsIntersectSpherical([[(175., 0.), (176., 0.), (176., 1.), (175., 1.), (175., 0.)]],
                               [[(178., 0.4), (-178., 0.4), (-178., 0.6), (178., 0.6), (178., 0.4)]]);
