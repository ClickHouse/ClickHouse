-- `polygonsUnionCartesian` over a polygon of more than 64 points. The overlay then builds the segment index of
-- the point locator of that geometry (`PointLocator::buildIndex`, src/Common/Geometry/Enrich.cpp): the range of
-- `x` of the geometry is cut into slabs and every slab gets the list of the segments that overlap it.
-- Expected behaviour: docs/reference/functions/regular-functions/geo/polygon.mdx --
-- `polygonsUnionCartesian` "calculates the union of polygons", `polygonAreaCartesian` returns the area.

-- `outline` is the rectangle [0, 20] x [0, 10] walked clockwise with 16 points on each edge, so 65 points and
-- area 200. Its point count is part of the result because the index is built only above 64 points. `bars` are
-- the 8 rectangles [k, k + 2] x [-2, 2] for k = 0 .. 7. Each bar overlaps its neighbour, so the overlay has to
-- compute the turns of `bars` with itself, and the bars cross the edge y = 0 of `outline`. The 8 bars together
-- are [0, 9] x [-2, 2], so the union is one polygon of area 200 + 9 * 2 = 218.

SELECT length(outline), length(u), round(polygonAreaCartesian(u), 6)
FROM
(
    WITH
        arrayConcat(
            arrayMap(i -> (0., 0.625 * i), range(16)),
            arrayMap(i -> (1.25 * i, 10.), range(16)),
            arrayMap(i -> (20., 10. - 0.625 * i), range(16)),
            arrayMap(i -> (20. - 1.25 * i, 0.), range(16)),
            [(0., 0.)]) AS points,
        arrayMap(k -> [[(k, -2.), (k, 2.), (k + 2., 2.), (k + 2., -2.), (k, -2.)]], arrayMap(j -> j * 1., range(8))) AS bars
    SELECT points AS outline, polygonsUnionCartesian([[points]], bars) AS u
);

-- The same with one more ring in the first polygon, of 3 points and therefore without an interior
-- (src/Common/Geometry/Enrich.cpp: "A ring of less points has no interior"). The index builder skips such a
-- ring, and the union is the same.

SELECT length(u), round(polygonAreaCartesian(u), 6)
FROM
(
    WITH
        arrayConcat(
            arrayMap(i -> (0., 0.625 * i), range(16)),
            arrayMap(i -> (1.25 * i, 10.), range(16)),
            arrayMap(i -> (20., 10. - 0.625 * i), range(16)),
            arrayMap(i -> (20. - 1.25 * i, 0.), range(16)),
            [(0., 0.)]) AS points,
        arrayMap(k -> [[(k, -2.), (k, 2.), (k + 2., 2.), (k + 2., -2.), (k, -2.)]], arrayMap(j -> j * 1., range(8))) AS bars
    SELECT polygonsUnionCartesian([[points, [(15., 5.), (16., 5.), (15., 5.)]]], bars) AS u
);
