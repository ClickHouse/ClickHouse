-- Areas of polygons and rings must not depend on winding direction.
SELECT areaCartesian(readWKTPolygon('POLYGON((0 0,0 4,4 4,4 0,0 0))'));
SELECT areaCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'));
SELECT areaCartesian(readWKTRing('POLYGON((0 0,4 0,4 4,0 4,0 0))'));
SELECT areaCartesian(readWKTRing('POLYGON((0 0,0 4,4 4,4 0,0 0))'));
SELECT areaCartesian(readWKT('POLYGON((0 0,4 0,4 4,0 4,0 0))'));

-- Holes subtract area even if the outer and inner rings are reversed or share winding.
SELECT areaCartesian(readWKTPolygon('POLYGON((0 0,0 4,4 4,4 0,0 0),(1 1,2 1,2 2,1 2,1 1))'));
SELECT areaCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0),(1 1,1 2,2 2,2 1,1 1))'));
SELECT areaCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0),(1 1,2 1,2 2,1 2,1 1))'));
SELECT areaCartesian(readWKTPolygon('POLYGON((0 0,0 4,4 4,4 0,0 0),(1 1,1 2,2 2,2 1,1 1))'));

-- Multiple holes must subtract independently of each ring's winding.
SELECT areaCartesian(readWKTPolygon('POLYGON((0 0,0 5,5 5,5 0,0 0),(1 1,2 1,2 2,1 2,1 1),(3 3,3 4,4 4,4 3,3 3))'));
SELECT areaCartesian(readWKTPolygon('POLYGON((0 0,5 0,5 5,0 5,0 0),(1 1,1 2,2 2,2 1,1 1),(3 3,4 3,4 4,3 4,3 3))'));

-- Opposite polygon winding within a MultiPolygon must not cancel areas.
SELECT areaCartesian(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 4,4 4,4 0,0 0)),((6 0,10 0,10 4,6 4,6 0)))'));
SELECT areaCartesian(readWKT('MULTIPOLYGON(((0 0,0 4,4 4,4 0,0 0)),((6 0,10 0,10 4,6 4,6 0)))'));
SELECT areaCartesian(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 4,4 4,4 0,0 0),(1 1,2 1,2 2,1 2,1 1)),((6 0,10 0,10 4,6 4,6 0)))'));
-- Each polygon's holes must also subtract before polygon areas are summed.
SELECT areaCartesian(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 4,4 4,4 0,0 0),(1 1,1 2,2 2,2 1,1 1)),((6 0,10 0,10 4,6 4,6 0),(7 1,8 1,8 2,7 2,7 1)))'));

-- Spherical areas must obey the same winding and hole rules.
SELECT round(areaSpherical(readWKTPolygon('POLYGON((0 0,0 1,1 1,1 0,0 0))')), 6);
SELECT round(areaSpherical(readWKTPolygon('POLYGON((0 0,1 0,1 1,0 1,0 0))')), 6);
SELECT round(areaSpherical(readWKTPolygon('POLYGON((0 0,0 4,4 4,4 0,0 0),(1 1,2 1,2 2,1 2,1 1))')), 6);
SELECT round(areaSpherical(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0),(1 1,1 2,2 2,2 1,1 1))')), 6);
SELECT round(areaSpherical(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 1,1 1,1 0,0 0)),((2 0,3 0,3 1,2 1,2 0)))')), 6);
SELECT round(areaSpherical(readWKT('MULTIPOLYGON(((0 0,0 1,1 1,1 0,0 0)),((2 0,3 0,3 1,2 1,2 0)))')), 6);

-- Ring geometries and antimeridian-crossing polygons must also be winding-independent.
SELECT round(areaSpherical(readWKTRing('POLYGON((0 0,0 1,1 1,1 0,0 0))')), 6);
SELECT round(areaSpherical(readWKTRing('POLYGON((0 0,1 0,1 1,0 1,0 0))')), 6);
SELECT round(areaSpherical(readWKTPolygon('POLYGON((179 0,179 1,-179 1,-179 0,179 0))')), 6);
SELECT round(areaSpherical(readWKTPolygon('POLYGON((179 0,-179 0,-179 1,179 1,179 0))')), 6);

-- An edge on opposite meridians passes through the north pole. Reverse the ring and exterior independently.
WITH
    [(0.,80.),(180.,80.),(90.,70.),(0.,80.)] AS points,
    [(-135.,60.),(-45.,60.),(45.,60.),(135.,60.),(-135.,60.)] AS exterior,
    if(number % 2, arrayReverse(points), points)::Ring AS r,
    [if(number < 2, exterior, arrayReverse(exterior)), r]::Polygon AS p
SELECT
    round(areaSpherical(r), 12),
    round(areaSpherical([r]::Polygon), 12),
    round(areaSpherical(p), 12),
    round(areaSpherical([p]::MultiPolygon), 12),
    round(areaSpherical(p::Geometry), 12)
FROM numbers(4);

-- The reflected and rotated triangle goes through the south pole and crosses the prime meridian.
WITH [(-90.,-80.),(90.,-80.),(0.,-70.),(-90.,-80.)]::Ring AS r
SELECT round(areaSpherical(r), 12), round(areaSpherical(arrayReverse(r)::Ring), 12);

-- Near a half-turn, the wrapped longitude difference can round to exactly pi.
WITH [(57.,80.),(-122.99999999999994,80.),(0.,70.),(57.,80.)]::Ring AS r
SELECT round(areaSpherical(r), 12), round(areaSpherical(arrayReverse(r)::Ring), 12);

-- Non-area geometries keep their zero result.
SELECT areaCartesian(readWKTPoint('POINT(0 0)')), areaCartesian(readWKTLineString('LINESTRING(0 0,1 1)'));

-- GeoParquet regression: the same negatively wound polygon has positive area as Polygon and Geometry.
SELECT areaCartesian(readWKTPolygon('POLYGON((-111 45,-111 49,-104 49,-104 45,-111 45))')), areaCartesian(readWKTPolygon('POLYGON((-111 45,-111 49,-104 49,-104 45,-111 45))')::Geometry);
