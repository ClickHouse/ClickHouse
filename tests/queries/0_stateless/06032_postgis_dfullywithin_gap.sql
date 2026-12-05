-- A segment is covered if the parts of it that are near enough to the other geometry leave no gap. A gap was compared
-- with a tolerance that is a part of the length of the segment (10^-12), so on a segment a billion long a gap
-- that is tens of times wider than the distance was not seen. Now the point in the middle of a gap tells if the gap
-- is real. The answers are the ones of PostGIS.

-- The first line ends 0.000244140625 before the end of the second one, and the distance is 0.00001; then 0.0003.
SELECT
    dFullyWithinCartesian('LINESTRING(0 0,1073741823.999755859375 0)', 'LINESTRING(0 0,1073741824 0)', 0.00001),
    dFullyWithinCartesian('LINESTRING(0 0,1073741823.999755859375 0)', 'LINESTRING(1073741824 0,0 0)', 0.00001),
    dFullyWithinCartesian('LINESTRING(0 0,1073741823.999755859375 0)', 'POINT(1073741824 0)', 0.00001),
    distanceCartesian('LINESTRING(0 0,1073741823.999755859375 0)', 'POINT(1073741824 0)'),
    dFullyWithinCartesian('LINESTRING(0 0,1073741823.999755859375 0)', 'LINESTRING(0 0,1073741824 0)', 0.0003);

-- A gap of 0.0003 in the middle of the first geometry: the distance is less than a half of it, then more.
SELECT
    dFullyWithinCartesian('MULTILINESTRING((0 0,500000000 0),(500000000.0003 0,1073741824 0))', 'LINESTRING(0 0,1073741824 0)', 0.00001),
    dFullyWithinCartesian('MULTILINESTRING((0 0,500000000 0),(500000000.0003 0,1073741824 0))', 'LINESTRING(0 0,1073741824 0)', 0.0001),
    dFullyWithinCartesian('MULTILINESTRING((0 0,500000000 0),(500000000.0003 0,1073741824 0))', 'LINESTRING(1073741824 0,0 0)', 0.0001),
    dFullyWithinCartesian('MULTILINESTRING((0 0,500000000 0),(500000000.0003 0,1073741824 0))', 'LINESTRING(0 0,1073741824 0)', 0.0002);

-- The same along a line that is not along an axis.
SELECT
    dFullyWithinCartesian('MULTILINESTRING((0 1,500000000 500000001),(500000000.0003 500000001.0003,1073741824 1073741825))', 'LINESTRING(0 1,1073741824 1073741825)', 0.0001),
    dFullyWithinCartesian('MULTILINESTRING((0 1,500000000 500000001),(500000000.0003 500000001.0003,1073741824 1073741825))', 'LINESTRING(0 1,1073741824 1073741825)', 0.0003);

-- Two discs that meet in the middle of the segment, and two that do not reach it.
SELECT
    dFullyWithinCartesian('MULTIPOINT(0 0,1073741824 0)', 'LINESTRING(0 0,1073741824 0)', 536870912),
    dFullyWithinCartesian('MULTIPOINT(0 0,1073741824 0)', 'LINESTRING(0 0,1073741824 0)', 536870911.9999),
    dFullyWithinCartesian('MULTIPOINT(0 0,2 0)', 'LINESTRING(0 0,2 0)', 1),
    dFullyWithinCartesian('MULTIPOINT(0 0,2 0)', 'LINESTRING(0 0,2 0)', 0.999999);

-- A line at the distance from the other one, exactly: every point of it is on the border of what is near enough.
SELECT
    dFullyWithinCartesian('LINESTRING(0 0,1 0,2 0)', 'LINESTRING(0 1,2 1)', 1),
    dFullyWithinCartesian('LINESTRING(0 0,1 0,2 0)', 'LINESTRING(0 1,2 1)', 0.999999),
    dFullyWithinCartesian('LINESTRING(0 0,3 4,6 8)', 'LINESTRING(-4 3,2 11)', 5),
    dFullyWithinCartesian('LINESTRING(0 0,3 4,6 8)', 'LINESTRING(-4 3,2 11)', 4.999999);

-- Polygons: the line goes 0.0003 out of a polygon, and over a gap of 0.0003 between two polygons.
SELECT
    dFullyWithinCartesian('POLYGON((0 0,1073741824 0,1073741824 10,0 10,0 0))', 'LINESTRING(0 5,1073741824.0003 5)', 0.00001),
    dFullyWithinCartesian('POLYGON((0 0,1073741824 0,1073741824 10,0 10,0 0))', 'LINESTRING(0 5,1073741824.0003 5)', 0.001),
    dFullyWithinCartesian('MULTIPOLYGON(((0 0,500000000 0,500000000 10,0 10,0 0)),((500000000.0003 0,1073741824 0,1073741824 10,500000000.0003 10,500000000.0003 0)))', 'LINESTRING(0 5,1073741824 5)', 0.00001),
    dFullyWithinCartesian('MULTIPOLYGON(((0 0,500000000 0,500000000 10,0 10,0 0)),((500000000.0003 0,1073741824 0,1073741824 10,500000000.0003 10,500000000.0003 0)))', 'LINESTRING(0 5,1073741824 5)', 0.0002);
