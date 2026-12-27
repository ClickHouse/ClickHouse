-- A member of a collection is computed as the same geometry alone is. A function that returns a point as it is returns
-- a point of a collection with the coordinates it has, also when another member has coordinates of another magnitude,
-- for which that member is calculated in another unit: there the coordinate 1e-170 next to 1e308 is zero.

SELECT '-- The functions that are applied to every member';
WITH 'GEOMETRYCOLLECTION(POINT(1e-170 1e308),POLYGON((0 0,1 0,1 1,0 1,0 0)))' AS g
SELECT asText(geometryN(forcePolygonCW(g), 1)), asText(forcePolygonCW(geometryN(g, 1))), asText(geometryN(forcePolygonCCW(g), 1)), asText(geometryN(forceRHR(g), 1)), asText(geometryN(segmentizeCartesian(g, 0.5), 1)), asText(geometryN(simplifyVW(g, 0.1), 1)), asText(geometryN(makeValid(g), 1));
WITH 'GEOMETRYCOLLECTION(POINT(1e-170 1e308),POLYGON((0 0,1 0,1 1,0 1,0 0)))' AS g
SELECT asText(forcePolygonCCW(g)), asText(segmentizeCartesian(g, 0.5)), arrayMap(x -> asText(x), subdivide(g, 8));

SELECT '-- The functions that take all the members together';
WITH 'GEOMETRYCOLLECTION(POINT(1e-170 1e308),LINESTRING(0 0,1 1))' AS g
SELECT asText(geometryN(simplifyPreserveTopology(g, 0), 1)), asText(geometryN(geometryNormalize(g), 2)), asText(simplifyPreserveTopology(g, 0)), asText(geometryNormalize(g));
WITH 'GEOMETRYCOLLECTION(MULTIPOINT((1e-170 1e308),(3e-170 2e-170)),LINESTRING(0 0,5 5,10 0),LINESTRING(5 -1,5 1),POINT(1e-170 1e308))' AS g
SELECT asText(simplifyPreserveTopology(g, 6)), asText(geometryNormalize(g));

SELECT '-- A member of an extreme magnitude is calculated in its unit, next to a point that is not';
WITH 'GEOMETRYCOLLECTION(POINT(1e-170 1e308),POLYGON((0 0,0 1e200,1e200 1e200,1e200 0,0 0)),LINESTRING(0 0,1e-200 1e-200,2e-200 0))' AS g
SELECT asText(forcePolygonCCW(g)), asText(geometryNormalize(g)), asText(segmentizeCartesian(g, 6e199));
-- Every member of the result is the result for the member.
WITH 'GEOMETRYCOLLECTION(POINT(1e-170 1e308),POLYGON((0 0,0 1e200,1e200 1e200,1e200 0,0 0)),LINESTRING(0 0,1e-200 1e-200,2e-200 0))' AS g
SELECT arrayAll(i -> asText(geometryN(forcePolygonCCW(g), i)) = asText(forcePolygonCCW(geometryN(g, i))), [1, 2, 3]),
       arrayAll(i -> asText(geometryN(forceRHR(g), i)) = asText(forceRHR(geometryN(g, i))), [1, 2, 3]),
       arrayAll(i -> asText(geometryN(segmentizeCartesian(g, 6e199), i)) = asText(segmentizeCartesian(geometryN(g, i), 6e199)), [1, 2, 3]),
       arrayAll(i -> asText(geometryN(simplifyVW(g, 0), i)) = asText(simplifyVW(geometryN(g, i), 0)), [1, 2, 3]),
       arrayAll(i -> asText(geometryN(makeValid(g), i)) = asText(makeValid(geometryN(g, i))), [1, 2, 3]),
       asText(geometryNormalize(g)) = concat('GEOMETRYCOLLECTION(', asText(geometryNormalize(geometryN(g, 2))), ',', asText(geometryNormalize(geometryN(g, 3))), ',', asText(geometryNormalize(geometryN(g, 1))), ')');
-- `simplifyPreserveTopology` compares the lines and the rings of all the members with each other, so they are in one unit,
-- where the line of the magnitude 1e-200 next to the polygon of 1e200 is a point; the points of the collection are as they are.
WITH 'GEOMETRYCOLLECTION(POINT(1e-170 1e308),POLYGON((0 0,0 1e200,1e200 1e200,1e200 0,0 0)),LINESTRING(0 0,1e-200 1e-200,2e-200 0))' AS g
SELECT asText(simplifyPreserveTopology(g, 0));

SELECT '-- The values of the data types';
WITH 'GEOMETRYCOLLECTION(POINT(1e-170 1e308),POLYGON((0 0,1 0,1 1,0 1,0 0)))' AS g, 'GEOMETRYCOLLECTION(POINT(1e-170 1e308),LINESTRING(0 0,1 1))' AS h
SELECT asText(geometryN(forcePolygonCW(readWKTGeometryCollection(g)), 1)), asText(geometryN(forcePolygonCW(readWKT(g)), 1)), asText(geometryN(geometryNormalize(readWKTGeometryCollection(h)), 2)), asText(geometryN(geometryNormalize(readWKT(h)), 2)), asText(geometryN(simplifyPreserveTopology(readWKTGeometryCollection(h), 0), 1)), asText(geometryN(simplifyPreserveTopology(readWKT(h), 0), 1));
SELECT number, asText(geometryN(forcePolygonCW(g), 1)), asText(geometryN(geometryNormalize(g), 2))
FROM (SELECT number, if(number % 2 = 0, 'GEOMETRYCOLLECTION(POINT(1e-170 1e308),POLYGON((0 0,1 0,1 1,0 1,0 0)))', 'GEOMETRYCOLLECTION(POINT(3 4),POLYGON((0 0,1 0,1 1,0 1,0 0)))') AS g FROM numbers(4))
ORDER BY number;

SELECT '-- The functions of the members, and of two geometries';
-- The area and the length are the sums of the ones of the members, each in its unit. For a function of two geometries
-- the points of a collection are one geometry, as a `MultiPoint` is: the same result as for it.
SELECT areaCartesian('GEOMETRYCOLLECTION(POLYGON((0 0,1e-100 0,1e-100 1e-100,0 0)),POLYGON((0 0,1e100 0,1e100 1e100,0 0)),POINT(1e308 1e-170))'), lengthCartesian('GEOMETRYCOLLECTION(LINESTRING(0 0,3e-200 4e-200),POINT(1e308 1e-170))'), lengthCartesian('LINESTRING(0 0,3e-200 4e-200)');
SELECT distanceCartesian('GEOMETRYCOLLECTION(LINESTRING(0 1e300,1 1e300),POINT(0 0))', 'POINT(3e-170 4e-170)'), distanceCartesian('POINT(0 0)', 'POINT(3e-170 4e-170)'), distanceCartesian('GEOMETRYCOLLECTION(POINT(0 1e308),POINT(0 0))', 'POINT(1e-170 0)') = distanceCartesian('MULTIPOINT((0 1e308),(0 0))', 'POINT(1e-170 0)'), intersectsCartesian('GEOMETRYCOLLECTION(POINT(0 1e308),POINT(0 0))', 'POINT(1e-170 0)'), intersectsCartesian('GEOMETRYCOLLECTION(POINT(0 1e308),POINT(1e-170 0))', 'POINT(1e-170 0)');
