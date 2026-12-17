-- A ring that repeats a vertex gives the primary key analysis a segment of zero length, and a key range where every
-- row has the same x gives it a box of zero width. The slab checks of `disjointSegmentBox`
-- (src/Common/Geometry/BoxPredicates.h) then compare the vertical slab of that zero-length segment with the y range
-- of the box: below the repeated vertex, above it, and around it. The counts below are the rows that belong to the
-- polygon, and the analysis may not prune a granule that holds such a row.
-- `pointInPolygon` checks whether the point belongs to the polygon on the plane and returns 1 when it does:
-- docs/reference/functions/regular-functions/geo/coordinates.mdx (pointInPolygon).

DROP TABLE IF EXISTS pip_below;
DROP TABLE IF EXISTS pip_above;
DROP TABLE IF EXISTS pip_around;

-- Every row is at x = 5, so the box of the granule is degenerate in x and the repeated vertex (5, 20) is in its slab.
CREATE TABLE pip_below (x Float64, y Float64) ENGINE = MergeTree ORDER BY (x, y)
    SETTINGS index_granularity = 8192;
CREATE TABLE pip_above (x Float64, y Float64) ENGINE = MergeTree ORDER BY (x, y)
    SETTINGS index_granularity = 8192;
CREATE TABLE pip_around (x Float64, y Float64) ENGINE = MergeTree ORDER BY (x, y)
    SETTINGS index_granularity = 8192;

INSERT INTO pip_below VALUES (5, 0), (5, 5), (5, 10);    -- the box is y [0, 10], below the repeated vertex
INSERT INTO pip_above VALUES (5, 22), (5, 23), (5, 30);  -- the box is y [22, 30], above it
INSERT INTO pip_around VALUES (5, 19), (5, 21);          -- the box is y [19, 21], around it

-- The polygon is the square [0, 10] x [0, 24] without the notch [4, 6] x [0, 20], an arch open downward.
-- Its ring repeats the vertex (5, 20), in the middle of the top side of the notch.
-- Every row of pip_below is in the notch, so none of them belongs to the polygon.
SELECT count() FROM pip_below
WHERE pointInPolygon((x, y), [(5, 20), (5, 20), (4, 20), (4, 0), (0, 0), (0, 24), (10, 24), (10, 0), (6, 0), (6, 20)]);
-- (5, 22) and (5, 23) are above the notch and below the top side of the square; (5, 30) is outside the square.
SELECT count() FROM pip_above
WHERE pointInPolygon((x, y), [(5, 20), (5, 20), (4, 20), (4, 0), (0, 0), (0, 24), (10, 24), (10, 0), (6, 0), (6, 20)]);
-- (5, 21) is above the notch, (5, 19) is in it.
SELECT count() FROM pip_around
WHERE pointInPolygon((x, y), [(5, 20), (5, 20), (4, 20), (4, 0), (0, 0), (0, 24), (10, 24), (10, 0), (6, 0), (6, 20)]);

DROP TABLE pip_below;
DROP TABLE pip_above;
DROP TABLE pip_around;
