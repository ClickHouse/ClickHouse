-- The functions of geometries on the surface of the Earth, with the behaviour of the functions of PostGIS
-- for the `geography` type: the coordinates are the longitude and the latitude in degrees, the results are in meters,
-- square meters and radians. `...Spheroid` is on the WGS 84 spheroid, `...Spherical` on the sphere.
--
-- The queries of the first part run on PostGIS too, with the functions of `geography` there (the file with both
-- variants of every query is generated together with this test), and their reference is what PostGIS 3.7 returns.
-- The second part is what PostGIS cannot run, or does in another way.

-- The distance on the spheroid: every pair of types.
SELECT round(distanceSpheroid('POINT(2.35 48.86)', 'POINT(-0.13 51.51)'), 6);
SELECT round(distanceSpheroid('POINT(2.35 48.86)', 'MULTIPOINT((27 27),(-20 5),(60 30))'), 6);
SELECT round(distanceSpheroid('POINT(2.35 48.86)', 'LINESTRING(-10 40,5 45,20 50)'), 6);
SELECT round(distanceSpheroid('POINT(2.35 48.86)', 'MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))'), 6);
SELECT round(distanceSpheroid('POINT(2.35 48.86)', 'POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))'), 6);
SELECT round(distanceSpheroid('POINT(2.35 48.86)', 'MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))'), 6);
SELECT round(distanceSpheroid('MULTIPOINT((10 10),(12 14),(-5 20))', 'POINT(-0.13 51.51)'), 6);
SELECT round(distanceSpheroid('MULTIPOINT((10 10),(12 14),(-5 20))', 'MULTIPOINT((27 27),(-20 5),(60 30))'), 6);
SELECT round(distanceSpheroid('MULTIPOINT((10 10),(12 14),(-5 20))', 'LINESTRING(-10 40,5 45,20 50)'), 6);
SELECT round(distanceSpheroid('MULTIPOINT((10 10),(12 14),(-5 20))', 'MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))'), 6);
SELECT round(distanceSpheroid('MULTIPOINT((10 10),(12 14),(-5 20))', 'POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))'), 6);
SELECT round(distanceSpheroid('MULTIPOINT((10 10),(12 14),(-5 20))', 'MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))'), 6);
SELECT round(distanceSpheroid('LINESTRING(0 0,10 10,20 5)', 'POINT(-0.13 51.51)'), 6);
SELECT round(distanceSpheroid('LINESTRING(0 0,10 10,20 5)', 'MULTIPOINT((27 27),(-20 5),(60 30))'), 6);
SELECT round(distanceSpheroid('LINESTRING(0 0,10 10,20 5)', 'LINESTRING(-10 40,5 45,20 50)'), 6);
SELECT round(distanceSpheroid('LINESTRING(0 0,10 10,20 5)', 'MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))'), 5);
SELECT round(distanceSpheroid('LINESTRING(0 0,10 10,20 5)', 'POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))'), 6);
SELECT round(distanceSpheroid('LINESTRING(0 0,10 10,20 5)', 'MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))'), 6);
SELECT round(distanceSpheroid('MULTILINESTRING((0 30,10 35),(15 30,25 40))', 'POINT(-0.13 51.51)'), 6);
SELECT round(distanceSpheroid('MULTILINESTRING((0 30,10 35),(15 30,25 40))', 'MULTIPOINT((27 27),(-20 5),(60 30))'), 6);
SELECT round(distanceSpheroid('MULTILINESTRING((0 30,10 35),(15 30,25 40))', 'LINESTRING(-10 40,5 45,20 50)'), 6);
SELECT round(distanceSpheroid('MULTILINESTRING((0 30,10 35),(15 30,25 40))', 'MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))'), 6);
SELECT round(distanceSpheroid('MULTILINESTRING((0 30,10 35),(15 30,25 40))', 'POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))'), 6);
SELECT round(distanceSpheroid('MULTILINESTRING((0 30,10 35),(15 30,25 40))', 'MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))'), 6);
SELECT round(distanceSpheroid('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'POINT(-0.13 51.51)'), 6);
SELECT round(distanceSpheroid('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'MULTIPOINT((27 27),(-20 5),(60 30))'), 5);
SELECT round(distanceSpheroid('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'LINESTRING(-10 40,5 45,20 50)'), 6);
SELECT round(distanceSpheroid('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))'), 6);
SELECT round(distanceSpheroid('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))'), 6);
SELECT round(distanceSpheroid('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))'), 6);
SELECT round(distanceSpheroid('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 'POINT(-0.13 51.51)'), 6);
SELECT round(distanceSpheroid('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 'MULTIPOINT((27 27),(-20 5),(60 30))'), 6);
SELECT round(distanceSpheroid('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 'LINESTRING(-10 40,5 45,20 50)'), 5);
SELECT round(distanceSpheroid('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 'MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))'), 6);
SELECT round(distanceSpheroid('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 'POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))'), 6);
SELECT round(distanceSpheroid('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 'MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))'), 6);

-- The distance on the sphere.
SELECT round(distanceSpherical('POINT(2.35 48.86)', 'POINT(-0.13 51.51)'), 6);
SELECT round(distanceSpherical('MULTIPOINT((27 27),(-20 5),(60 30))', 'POINT(2.35 48.86)'), 6);
SELECT round(distanceSpherical('POINT(2.35 48.86)', 'LINESTRING(-10 40,5 45,20 50)'), 6);
SELECT round(distanceSpherical('MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))', 'POINT(2.35 48.86)'), 6);
SELECT round(distanceSpherical('POINT(2.35 48.86)', 'POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))'), 6);
SELECT round(distanceSpherical('MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))', 'POINT(2.35 48.86)'), 6);
SELECT round(distanceSpherical('MULTIPOINT((10 10),(12 14),(-5 20))', 'POINT(-0.13 51.51)'), 6);
SELECT round(distanceSpherical('MULTIPOINT((27 27),(-20 5),(60 30))', 'MULTIPOINT((10 10),(12 14),(-5 20))'), 6);
SELECT round(distanceSpherical('MULTIPOINT((10 10),(12 14),(-5 20))', 'LINESTRING(-10 40,5 45,20 50)'), 6);
SELECT round(distanceSpherical('MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))', 'MULTIPOINT((10 10),(12 14),(-5 20))'), 6);
SELECT round(distanceSpherical('MULTIPOINT((10 10),(12 14),(-5 20))', 'POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))'), 6);
SELECT round(distanceSpherical('MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))', 'MULTIPOINT((10 10),(12 14),(-5 20))'), 6);
SELECT round(distanceSpherical('LINESTRING(0 0,10 10,20 5)', 'POINT(-0.13 51.51)'), 6);
SELECT round(distanceSpherical('MULTIPOINT((27 27),(-20 5),(60 30))', 'LINESTRING(0 0,10 10,20 5)'), 6);
SELECT round(distanceSpherical('LINESTRING(0 0,10 10,20 5)', 'LINESTRING(-10 40,5 45,20 50)'), 6);
SELECT round(distanceSpherical('MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))', 'LINESTRING(0 0,10 10,20 5)'), 6);
SELECT round(distanceSpherical('LINESTRING(0 0,10 10,20 5)', 'POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))'), 6);
SELECT round(distanceSpherical('MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))', 'LINESTRING(0 0,10 10,20 5)'), 6);
SELECT round(distanceSpherical('MULTILINESTRING((0 30,10 35),(15 30,25 40))', 'POINT(-0.13 51.51)'), 6);
SELECT round(distanceSpherical('MULTIPOINT((27 27),(-20 5),(60 30))', 'MULTILINESTRING((0 30,10 35),(15 30,25 40))'), 6);
SELECT round(distanceSpherical('MULTILINESTRING((0 30,10 35),(15 30,25 40))', 'LINESTRING(-10 40,5 45,20 50)'), 6);
SELECT round(distanceSpherical('MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))', 'MULTILINESTRING((0 30,10 35),(15 30,25 40))'), 6);
SELECT round(distanceSpherical('MULTILINESTRING((0 30,10 35),(15 30,25 40))', 'POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))'), 6);
SELECT round(distanceSpherical('MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))', 'MULTILINESTRING((0 30,10 35),(15 30,25 40))'), 6);
SELECT round(distanceSpherical('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'POINT(-0.13 51.51)'), 6);
SELECT round(distanceSpherical('MULTIPOINT((27 27),(-20 5),(60 30))', 'POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), 6);
SELECT round(distanceSpherical('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'LINESTRING(-10 40,5 45,20 50)'), 6);
SELECT round(distanceSpherical('MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))', 'POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), 6);
SELECT round(distanceSpherical('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))'), 6);
SELECT round(distanceSpherical('MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))', 'POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), 6);
SELECT round(distanceSpherical('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 'POINT(-0.13 51.51)'), 6);
SELECT round(distanceSpherical('MULTIPOINT((27 27),(-20 5),(60 30))', 'MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))'), 6);
SELECT round(distanceSpherical('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 'LINESTRING(-10 40,5 45,20 50)'), 6);
SELECT round(distanceSpherical('MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))', 'MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))'), 6);
SELECT round(distanceSpherical('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 'POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))'), 6);
SELECT round(distanceSpherical('MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))', 'MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))'), 6);

-- The distance on a sphere of another radius: the unit sphere (an angle in radians), and the Moon.
SELECT round(distanceSpherical('POINT(2.3522 48.8566)', 'POINT(-0.1276 51.5072)', 1), 9);
SELECT round(distanceSpherical('LINESTRING(0 0,10 10,20 5)', 'POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))', 1737400), 6);
SELECT round(distanceSpherical('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 'MULTIPOINT((27 27),(-20 5),(60 30))', 0), 6);

-- The names of PostGIS.
SELECT round(ST_DistanceSpheroid('POINT(2.3522 48.8566)', 'POINT(-0.1276 51.5072)'), 6);
SELECT round(ST_DistanceSpheroid('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'LINESTRING(-10 40,5 45,20 50)'), 6);
SELECT round(ST_DistanceSphere('POINT(2.3522 48.8566)', 'POINT(-0.1276 51.5072)'), 6);
SELECT round(ST_DistanceSphere('MULTILINESTRING((0 30,10 35),(15 30,25 40))', 'MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))'), 6);
SELECT round(ST_DistanceSphere('POINT(2.3522 48.8566)', 'POINT(-0.1276 51.5072)', 6371000), 6);

-- Geometries with common points are at the distance zero; a polygon in a hole of another one is not.
SELECT round(distanceSpheroid('POINT(20 22)', 'POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), 6);
SELECT intersectsSpherical('POINT(20 22)', 'POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))');
SELECT round(distanceSpheroid('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'LINESTRING(0 25,50 25)'), 6);
SELECT intersectsSpherical('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'LINESTRING(0 25,50 25)');
SELECT round(distanceSpheroid('LINESTRING(0 0,10 10,20 5)', 'LINESTRING(0 10,10 0)'), 6);
SELECT intersectsSpherical('LINESTRING(0 0,10 10,20 5)', 'LINESTRING(0 10,10 0)');
SELECT round(distanceSpheroid('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'POLYGON((30 30,50 30,50 50,30 50,30 30))'), 6);
SELECT intersectsSpherical('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'POLYGON((30 30,50 30,50 50,30 50,30 30))');
SELECT round(distanceSpheroid('POLYGON((16 21,18 21,18 23,16 23,16 21))', 'POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), 6);
SELECT intersectsSpherical('POLYGON((16 21,18 21,18 23,16 23,16 21))', 'POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))');
SELECT round(distanceSpheroid('MULTIPOINT((10 10),(50 50))', 'LINESTRING(0 0,10 10,20 5)'), 6);
SELECT intersectsSpherical('MULTIPOINT((10 10),(50 50))', 'LINESTRING(0 0,10 10,20 5)');
SELECT round(distanceSpheroid('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'POLYGON((35 10,50 10,50 0,35 10))'), 6);
SELECT intersectsSpherical('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'POLYGON((35 10,50 10,50 0,35 10))');
SELECT round(distanceSpheroid('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 'MULTILINESTRING((0 0,5 5),(12 12,25 30))'), 6);
SELECT intersectsSpherical('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 'MULTILINESTRING((0 0,5 5),(12 12,25 30))');
SELECT round(distanceSpheroid('POLYGON((26 27,28 27,28 29,26 29,26 27))', 'POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), 6);
SELECT round(distanceSpherical('POLYGON((26 27,28 27,28 29,26 29,26 27))', 'POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), 6);
SELECT intersectsSpherical('POLYGON((26 27,28 27,28 29,26 29,26 27))', 'POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))');

-- Whether the geometries intersect: every pair of types.
SELECT intersectsSpherical('POINT(2.35 48.86)', 'POINT(-0.13 51.51)');
SELECT intersectsSpherical('POINT(2.35 48.86)', 'MULTIPOINT((27 27),(-20 5),(60 30))');
SELECT intersectsSpherical('POINT(2.35 48.86)', 'LINESTRING(-10 40,5 45,20 50)');
SELECT intersectsSpherical('POINT(2.35 48.86)', 'MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))');
SELECT intersectsSpherical('POINT(2.35 48.86)', 'POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))');
SELECT intersectsSpherical('POINT(2.35 48.86)', 'MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))');
SELECT intersectsSpherical('MULTIPOINT((10 10),(12 14),(-5 20))', 'POINT(-0.13 51.51)');
SELECT intersectsSpherical('MULTIPOINT((10 10),(12 14),(-5 20))', 'MULTIPOINT((27 27),(-20 5),(60 30))');
SELECT intersectsSpherical('MULTIPOINT((10 10),(12 14),(-5 20))', 'LINESTRING(-10 40,5 45,20 50)');
SELECT intersectsSpherical('MULTIPOINT((10 10),(12 14),(-5 20))', 'MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))');
SELECT intersectsSpherical('MULTIPOINT((10 10),(12 14),(-5 20))', 'POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))');
SELECT intersectsSpherical('MULTIPOINT((10 10),(12 14),(-5 20))', 'MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))');
SELECT intersectsSpherical('LINESTRING(0 0,10 10,20 5)', 'POINT(-0.13 51.51)');
SELECT intersectsSpherical('LINESTRING(0 0,10 10,20 5)', 'MULTIPOINT((27 27),(-20 5),(60 30))');
SELECT intersectsSpherical('LINESTRING(0 0,10 10,20 5)', 'LINESTRING(-10 40,5 45,20 50)');
SELECT intersectsSpherical('LINESTRING(0 0,10 10,20 5)', 'MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))');
SELECT intersectsSpherical('LINESTRING(0 0,10 10,20 5)', 'POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))');
SELECT intersectsSpherical('LINESTRING(0 0,10 10,20 5)', 'MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))');
SELECT intersectsSpherical('MULTILINESTRING((0 30,10 35),(15 30,25 40))', 'POINT(-0.13 51.51)');
SELECT intersectsSpherical('MULTILINESTRING((0 30,10 35),(15 30,25 40))', 'MULTIPOINT((27 27),(-20 5),(60 30))');
SELECT intersectsSpherical('MULTILINESTRING((0 30,10 35),(15 30,25 40))', 'LINESTRING(-10 40,5 45,20 50)');
SELECT intersectsSpherical('MULTILINESTRING((0 30,10 35),(15 30,25 40))', 'MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))');
SELECT intersectsSpherical('MULTILINESTRING((0 30,10 35),(15 30,25 40))', 'POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))');
SELECT intersectsSpherical('MULTILINESTRING((0 30,10 35),(15 30,25 40))', 'MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))');
SELECT intersectsSpherical('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'POINT(-0.13 51.51)');
SELECT intersectsSpherical('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'MULTIPOINT((27 27),(-20 5),(60 30))');
SELECT intersectsSpherical('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'LINESTRING(-10 40,5 45,20 50)');
SELECT intersectsSpherical('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))');
SELECT intersectsSpherical('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))');
SELECT intersectsSpherical('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))');
SELECT intersectsSpherical('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 'POINT(-0.13 51.51)');
SELECT intersectsSpherical('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 'MULTIPOINT((27 27),(-20 5),(60 30))');
SELECT intersectsSpherical('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 'LINESTRING(-10 40,5 45,20 50)');
SELECT intersectsSpherical('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 'MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))');
SELECT intersectsSpherical('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 'POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))');
SELECT intersectsSpherical('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 'MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))');

-- Whether the geometries are within a distance: a little more and a little less than the distance between them.
SELECT dWithinSpheroid('POINT(2.35 48.86)', 'POINT(-0.13 51.51)', 343876);
SELECT dWithinSpheroid('POINT(2.35 48.86)', 'POINT(-0.13 51.51)', 343806);
SELECT dWithinSpherical('MULTIPOINT((27 27),(-20 5),(60 30))', 'POINT(2.35 48.86)', 3224214);
SELECT dWithinSpherical('MULTIPOINT((27 27),(-20 5),(60 30))', 'POINT(2.35 48.86)', 3223568);
SELECT dWithinSpheroid('POINT(2.35 48.86)', 'MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))', 6836753);
SELECT dWithinSpheroid('POINT(2.35 48.86)', 'MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))', 6835385);
SELECT dWithinSpherical('POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))', 'POINT(2.35 48.86)', 5993914);
SELECT dWithinSpherical('POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))', 'POINT(2.35 48.86)', 5992714);
SELECT dWithinSpheroid('MULTIPOINT((10 10),(12 14),(-5 20))', 'POINT(-0.13 51.51)', 3522632);
SELECT dWithinSpheroid('MULTIPOINT((10 10),(12 14),(-5 20))', 'POINT(-0.13 51.51)', 3521926);
SELECT dWithinSpherical('MULTIPOINT((27 27),(-20 5),(60 30))', 'MULTIPOINT((10 10),(12 14),(-5 20))', 2124766);
SELECT dWithinSpherical('MULTIPOINT((27 27),(-20 5),(60 30))', 'MULTIPOINT((10 10),(12 14),(-5 20))', 2124340);
SELECT dWithinSpheroid('MULTIPOINT((10 10),(12 14),(-5 20))', 'MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))', 4464239);
SELECT dWithinSpheroid('MULTIPOINT((10 10),(12 14),(-5 20))', 'MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))', 4463345);
SELECT dWithinSpherical('POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))', 'MULTIPOINT((10 10),(12 14),(-5 20))', 1990188);
SELECT dWithinSpherical('POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))', 'MULTIPOINT((10 10),(12 14),(-5 20))', 1989789);
SELECT dWithinSpheroid('LINESTRING(0 0,10 10,20 5)', 'POINT(-0.13 51.51)', 4695163);
SELECT dWithinSpheroid('LINESTRING(0 0,10 10,20 5)', 'POINT(-0.13 51.51)', 4694223);
SELECT dWithinSpherical('MULTIPOINT((27 27),(-20 5),(60 30))', 'LINESTRING(0 0,10 10,20 5)', 2289811);
SELECT dWithinSpherical('MULTIPOINT((27 27),(-20 5),(60 30))', 'LINESTRING(0 0,10 10,20 5)', 2289352);
SELECT dWithinSpheroid('LINESTRING(0 0,10 10,20 5)', 'MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))', 3381143);
SELECT dWithinSpheroid('LINESTRING(0 0,10 10,20 5)', 'MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))', 3380466);
SELECT dWithinSpherical('POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))', 'LINESTRING(0 0,10 10,20 5)', 556031);
SELECT dWithinSpherical('POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))', 'LINESTRING(0 0,10 10,20 5)', 555919);
SELECT dWithinSpheroid('MULTILINESTRING((0 30,10 35),(15 30,25 40))', 'POINT(-0.13 51.51)', 2005941);
SELECT dWithinSpheroid('MULTILINESTRING((0 30,10 35),(15 30,25 40))', 'POINT(-0.13 51.51)', 2005539);
SELECT dWithinSpherical('MULTIPOINT((27 27),(-20 5),(60 30))', 'MULTILINESTRING((0 30,10 35),(15 30,25 40))', 1115592);
SELECT dWithinSpherical('MULTIPOINT((27 27),(-20 5),(60 30))', 'MULTILINESTRING((0 30,10 35),(15 30,25 40))', 1115368);
SELECT dWithinSpheroid('MULTILINESTRING((0 30,10 35),(15 30,25 40))', 'MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))', 4794153);
SELECT dWithinSpheroid('MULTILINESTRING((0 30,10 35),(15 30,25 40))', 'MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))', 4793193);
SELECT dWithinSpherical('POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))', 'MULTILINESTRING((0 30,10 35),(15 30,25 40))', 3892217);
SELECT dWithinSpherical('POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))', 'MULTILINESTRING((0 30,10 35),(15 30,25 40))', 3891438);
SELECT dWithinSpheroid('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'POINT(-0.13 51.51)', 1731862);
SELECT dWithinSpheroid('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'POINT(-0.13 51.51)', 1731515);
SELECT dWithinSpherical('MULTIPOINT((27 27),(-20 5),(60 30))', 'POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 275647);
SELECT dWithinSpherical('MULTIPOINT((27 27),(-20 5),(60 30))', 'POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 275591);
SELECT dWithinSpheroid('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))', 1995898);
SELECT dWithinSpheroid('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))', 1995498);
SELECT dWithinSpherical('POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))', 'POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 2987381);
SELECT dWithinSpherical('POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))', 'POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 2986783);
SELECT dWithinSpheroid('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 'POINT(-0.13 51.51)', 1653677);
SELECT dWithinSpheroid('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 'POINT(-0.13 51.51)', 1653345);
SELECT dWithinSpherical('MULTIPOINT((27 27),(-20 5),(60 30))', 'MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 0);
SELECT dWithinSpherical('MULTIPOINT((27 27),(-20 5),(60 30))', 'MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 0);
SELECT dWithinSpheroid('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 'MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))', 1927062);
SELECT dWithinSpheroid('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 'MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))', 1926676);
SELECT dWithinSpherical('POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))', 'MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 1990188);
SELECT dWithinSpherical('POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))', 'MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 1989789);
SELECT dWithinSpheroid('POINT(2.3522 48.8566)', 'POINT(-0.1276 51.5072)', 0);
SELECT dWithinSpherical('POINT(2.3522 48.8566)', 'POINT(2.3522 48.8566)', 0);
SELECT dWithinSpheroid('POINT(2.3522 48.8566)', 'POINT(-0.1276 51.5072)', -1);
SELECT dWithinSpherical('POINT(20 22)', 'POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 0);
SELECT dWithinSpheroid('POLYGON((26 27,28 27,28 29,26 29,26 27))', 'POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 0);

-- The nearest point of the first geometry, and the line between the nearest points.
SELECT asText(closestPointSpheroid('POINT(2.35 48.86)', 'POINT(-0.13 51.51)'), 9);
SELECT asText(shortestLineSpherical('MULTIPOINT((27 27),(-20 5),(60 30))', 'POINT(2.35 48.86)'), 9);
SELECT asText(closestPointSpherical('POINT(2.35 48.86)', 'LINESTRING(-10 40,5 45,20 50)'), 9);
SELECT asText(shortestLineSpheroid('MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))', 'POINT(2.35 48.86)'), 9);
SELECT asText(closestPointSpheroid('POINT(2.35 48.86)', 'POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))'), 9);
SELECT asText(shortestLineSpherical('MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))', 'POINT(2.35 48.86)'), 9);
SELECT asText(closestPointSpherical('MULTIPOINT((10 10),(12 14),(-5 20))', 'POINT(-0.13 51.51)'), 9);
SELECT asText(shortestLineSpheroid('MULTIPOINT((27 27),(-20 5),(60 30))', 'MULTIPOINT((10 10),(12 14),(-5 20))'), 9);
SELECT asText(closestPointSpheroid('MULTIPOINT((10 10),(12 14),(-5 20))', 'LINESTRING(-10 40,5 45,20 50)'), 9);
SELECT asText(shortestLineSpherical('MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))', 'MULTIPOINT((10 10),(12 14),(-5 20))'), 9);
SELECT asText(closestPointSpherical('MULTIPOINT((10 10),(12 14),(-5 20))', 'POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))'), 9);
SELECT asText(shortestLineSpheroid('MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))', 'MULTIPOINT((10 10),(12 14),(-5 20))'), 9);
SELECT asText(closestPointSpheroid('LINESTRING(0 0,10 10,20 5)', 'POINT(-0.13 51.51)'), 9);
SELECT asText(shortestLineSpherical('MULTIPOINT((27 27),(-20 5),(60 30))', 'LINESTRING(0 0,10 10,20 5)'), 9);
SELECT asText(closestPointSpherical('LINESTRING(0 0,10 10,20 5)', 'LINESTRING(-10 40,5 45,20 50)'), 9);
SELECT asText(shortestLineSpheroid('MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))', 'LINESTRING(0 0,10 10,20 5)'), 9);
SELECT asText(closestPointSpheroid('LINESTRING(0 0,10 10,20 5)', 'POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))'), 9);
SELECT asText(shortestLineSpherical('MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))', 'LINESTRING(0 0,10 10,20 5)'), 9);
SELECT asText(closestPointSpherical('MULTILINESTRING((0 30,10 35),(15 30,25 40))', 'POINT(-0.13 51.51)'), 9);
SELECT asText(shortestLineSpheroid('MULTIPOINT((27 27),(-20 5),(60 30))', 'MULTILINESTRING((0 30,10 35),(15 30,25 40))'), 9);
SELECT asText(closestPointSpheroid('MULTILINESTRING((0 30,10 35),(15 30,25 40))', 'LINESTRING(-10 40,5 45,20 50)'), 9);
SELECT asText(shortestLineSpherical('MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))', 'MULTILINESTRING((0 30,10 35),(15 30,25 40))'), 9);
SELECT asText(closestPointSpherical('MULTILINESTRING((0 30,10 35),(15 30,25 40))', 'POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))'), 9);
SELECT asText(shortestLineSpheroid('MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))', 'MULTILINESTRING((0 30,10 35),(15 30,25 40))'), 9);
SELECT asText(closestPointSpheroid('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'POINT(-0.13 51.51)'), 9);
SELECT asText(shortestLineSpherical('MULTIPOINT((27 27),(-20 5),(60 30))', 'POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), 9);
SELECT asText(closestPointSpherical('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'LINESTRING(-10 40,5 45,20 50)'), 9);
SELECT asText(shortestLineSpheroid('MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))', 'POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), 9);
SELECT asText(closestPointSpheroid('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))'), 9);
SELECT asText(shortestLineSpherical('MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))', 'POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), 9);
SELECT asText(closestPointSpherical('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 'POINT(-0.13 51.51)'), 9);
SELECT asText(shortestLineSpheroid('MULTIPOINT((27 27),(-20 5),(60 30))', 'MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))'), 9);
SELECT asText(closestPointSpheroid('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 'LINESTRING(-10 40,5 45,20 50)'), 9);
SELECT asText(shortestLineSpherical('MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))', 'MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))'), 9);
SELECT asText(closestPointSpherical('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 'POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))'), 9);
SELECT asText(shortestLineSpheroid('MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))', 'MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))'), 9);
SELECT asText(closestPointSpheroid('POINT(20 22)', 'POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), 9);
SELECT asText(shortestLineSpherical('POINT(20 22)', 'POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), 9);
SELECT asText(closestPointSpherical('LINESTRING(0 0,10 10)', 'POINT(5 0)'), 9);
SELECT asText(shortestLineSpheroid('LINESTRING(0 0,10 10)', 'POINT(5 0)'), 9);

-- The poles and the antimeridian.
SELECT round(distanceSpheroid('POINT(0 90)', 'POINT(0 -90)'), 5);
SELECT round(distanceSpherical('POINT(0 90)', 'POINT(0 -90)'), 6);
SELECT round(distanceSpheroid('POINT(0 90)', 'POINT(123 90)'), 6);
SELECT round(distanceSpheroid('POINT(180 0)', 'POINT(-180 0)'), 6);
SELECT intersectsSpherical('POINT(180 0)', 'POINT(-180 0)');
SELECT round(distanceSpheroid('POINT(179 0)', 'POINT(-179 0)'), 6);
SELECT round(distanceSpherical('POINT(179 0)', 'POINT(-179 0)'), 6);
SELECT round(distanceSpheroid('LINESTRING(170 -10,-170 10)', 'POINT(175 5)'), 6);
SELECT asText(closestPointSpheroid('LINESTRING(170 -10,-170 10)', 'POINT(175 5)'), 9);
SELECT asText(shortestLineSpherical('POINT(-175 -5)', 'LINESTRING(170 -10,-170 10)'), 9);
SELECT intersectsSpherical('LINESTRING(170 0,-170 0)', 'LINESTRING(180 -5,180 5)');
SELECT round(distanceSpheroid('POLYGON((170 -10,-170 -10,-170 10,170 10,170 -10))', 'POINT(180 0)'), 6);
SELECT round(distanceSpheroid('POLYGON((170 -10,-170 -10,-170 10,170 10,170 -10))', 'POINT(160 0)'), 6);
SELECT intersectsSpherical('POLYGON((170 -10,-170 -10,-170 10,170 10,170 -10))', 'POINT(-175 5)');
SELECT intersectsSpherical('POLYGON((170 -10,-170 -10,-170 10,170 10,170 -10))', 'POINT(0 0)');
SELECT round(distanceSpheroid('POLYGON((0 80,90 80,180 80,-90 80,0 80))', 'POINT(0 90)'), 6);
SELECT intersectsSpherical('POLYGON((0 80,90 80,180 80,-90 80,0 80))', 'POINT(33 85)');
SELECT round(distanceSpheroid('POLYGON((0 80,90 80,180 80,-90 80,0 80))', 'POINT(45 70)'), 6);
SELECT round(distanceSpherical('POLYGON((0 80,90 80,180 80,-90 80,0 80))', 'POLYGON((0 -70,-120 -70,120 -70,0 -70))'), 6);
SELECT dWithinSpheroid('POLYGON((0 80,90 80,180 80,-90 80,0 80))', 'POINT(45 70)', 1000000);
SELECT intersectsSpherical('POLYGON((0 -70,-120 -70,120 -70,0 -70))', 'POINT(77 -90)');
SELECT asText(closestPointSpherical('POLYGON((0 -70,-120 -70,120 -70,0 -70))', 'POINT(0 -60)'), 9);

-- Two points on the two sides of the antimeridian, 3 nm from each other, are different points; the longitude -180 is 180.
SELECT intersectsSpherical('POINT(-179.99999999999997 0)', 'POINT(180 0)');
SELECT dWithinSpherical('POINT(-179.99999999999997 0)', 'POINT(180 0)', 0);
SELECT dWithinSpheroid('POINT(-179.99999999999997 0)', 'POINT(180 0)', 0);
SELECT dWithinSpherical('POINT(180 0)', 'POINT(-179.99999999999997 0)', 0);
SELECT dWithinSpheroid('POINT(180 0)', 'POINT(-179.99999999999997 0)', 0);
SELECT round(distanceSpherical('POINT(-179.99999999999997 0)', 'POINT(180 0)'), 6);
SELECT round(distanceSpheroid('POINT(-179.99999999999997 0)', 'POINT(180 0)'), 6);
SELECT intersectsSpherical('POINT(179.99999999999997 10)', 'POINT(-180 10)');
SELECT dWithinSpherical('POINT(179.99999999999997 10)', 'POINT(-180 10)', 0);
SELECT dWithinSpheroid('POINT(179.99999999999997 10)', 'POINT(-180 10)', 0);

-- Coordinates out of the ranges are brought into them.
SELECT round(distanceSpheroid('POINT(190 0)', 'POINT(-170 0)'), 6);
SELECT round(distanceSpheroid('POINT(0 95)', 'POINT(0 85)'), 6);
SELECT round(distanceSpherical('POINT(370 10)', 'POINT(0 0)'), 6);
SELECT asText(closestPointSpheroid('LINESTRING(350 -5,370 5)', 'POINT(3 0)'), 9);

-- An empty geometry: no distance, no nearest points, nothing intersects it and nothing is within a distance.
SELECT round(distanceSpheroid('POINT EMPTY', 'POINT(-0.13 51.51)'), 6);
SELECT round(distanceSpherical('POINT(2.35 48.86)', 'MULTIPOINT EMPTY'), 6);
SELECT intersectsSpherical('POINT EMPTY', 'LINESTRING(-10 40,5 45,20 50)');
SELECT round(distanceSpheroid('MULTIPOINT EMPTY', 'MULTIPOINT((27 27),(-20 5),(60 30))'), 6);
SELECT round(distanceSpherical('MULTIPOINT((10 10),(12 14),(-5 20))', 'LINESTRING EMPTY'), 6);
SELECT intersectsSpherical('MULTIPOINT EMPTY', 'MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))');
SELECT round(distanceSpheroid('LINESTRING EMPTY', 'LINESTRING(-10 40,5 45,20 50)'), 6);
SELECT round(distanceSpherical('LINESTRING(0 0,10 10,20 5)', 'MULTILINESTRING EMPTY'), 6);
SELECT intersectsSpherical('LINESTRING EMPTY', 'POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))');
SELECT round(distanceSpheroid('MULTILINESTRING EMPTY', 'MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))'), 6);
SELECT round(distanceSpherical('MULTILINESTRING((0 30,10 35),(15 30,25 40))', 'POLYGON EMPTY'), 6);
SELECT intersectsSpherical('MULTILINESTRING EMPTY', 'MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))');
SELECT round(distanceSpheroid('POLYGON EMPTY', 'POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))'), 6);
SELECT round(distanceSpherical('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'MULTIPOLYGON EMPTY'), 6);
SELECT intersectsSpherical('POLYGON EMPTY', 'POINT(-0.13 51.51)');
SELECT round(distanceSpheroid('MULTIPOLYGON EMPTY', 'MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))'), 6);
SELECT round(distanceSpherical('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 'POINT EMPTY'), 6);
SELECT intersectsSpherical('MULTIPOLYGON EMPTY', 'MULTIPOINT((27 27),(-20 5),(60 30))');
SELECT round(distanceSpheroid('POINT EMPTY', 'POLYGON EMPTY'), 6);
SELECT dWithinSpheroid('POINT EMPTY', 'POINT(2.3522 48.8566)', 1000000000.0);
SELECT dWithinSpherical('POINT(2.3522 48.8566)', 'LINESTRING EMPTY', 1000000000.0);
SELECT asText(closestPointSpheroid('POLYGON EMPTY', 'POINT(2.3522 48.8566)'), 9);
SELECT asText(closestPointSpherical('POINT(2.3522 48.8566)', 'MULTIPOINT EMPTY'), 9);
SELECT asText(shortestLineSpheroid('POINT(2.3522 48.8566)', 'MULTIPOLYGON EMPTY'), 9);
SELECT asText(shortestLineSpherical('MULTILINESTRING EMPTY', 'POINT(2.3522 48.8566)'), 9);

-- The area and the perimeter.
SELECT round(areaSpheroid('POLYGON((0 0,1 0,1 1,0 1,0 0))'), 1);
SELECT round(areaSpheroid('POLYGON((0 0,10 0,10 10,0 10,0 0))'), 1);
SELECT round(areaSpheroid('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), 1);
SELECT round(areaSpheroid('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))'), 1);
SELECT round(areaSpheroid('POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))'), 1);
SELECT round(areaSpheroid('MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))'), 1);
SELECT round(areaSpheroid('POLYGON((0 80,90 80,180 80,-90 80,0 80))'), 0);
SELECT round(areaSpheroid('POLYGON((0 -70,-120 -70,120 -70,0 -70))'), 1);
SELECT round(areaSpheroid('POLYGON((170 -10,-170 -10,-170 10,170 10,170 -10))'), 1);
SELECT round(areaSpheroid('POLYGON((2.35 48.86,2.351 48.86,2.351 48.861,2.35 48.861,2.35 48.86))'), 1);
SELECT round(areaSpheroid('POLYGON((35 10,10 20,15 40,45 45,35 10),(20 30,30 20,35 35,20 30))'), 1);
SELECT round(areaSpheroid('POINT(2.35 48.86)'), 1);
SELECT round(areaSpheroid('MULTIPOINT((10 10),(12 14),(-5 20))'), 1);
SELECT round(areaSpheroid('LINESTRING(0 0,10 10,20 5)'), 1);
SELECT round(areaSpheroid('MULTILINESTRING((0 30,10 35),(15 30,25 40))'), 1);
SELECT round(areaSpheroid('POLYGON EMPTY'), 1);
SELECT round(areaSpheroid('MULTIPOLYGON EMPTY'), 1);
SELECT round(areaSpheroid('POINT EMPTY'), 1);
SELECT round(perimeterSpheroid('POLYGON((0 0,1 0,1 1,0 1,0 0))'), 6);
SELECT round(perimeterSpheroid('POLYGON((0 0,10 0,10 10,0 10,0 0))'), 5);
SELECT round(perimeterSpheroid('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), 6);
SELECT round(perimeterSpheroid('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))'), 6);
SELECT round(perimeterSpheroid('POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))'), 6);
SELECT round(perimeterSpheroid('MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))'), 6);
SELECT round(perimeterSpheroid('POLYGON((0 80,90 80,180 80,-90 80,0 80))'), 6);
SELECT round(perimeterSpheroid('POLYGON((0 -70,-120 -70,120 -70,0 -70))'), 6);
SELECT round(perimeterSpheroid('POLYGON((170 -10,-170 -10,-170 10,170 10,170 -10))'), 6);
SELECT round(perimeterSpheroid('POLYGON((2.35 48.86,2.351 48.86,2.351 48.861,2.35 48.861,2.35 48.86))'), 6);
SELECT round(perimeterSpheroid('POLYGON((35 10,10 20,15 40,45 45,35 10),(20 30,30 20,35 35,20 30))'), 6);
SELECT round(perimeterSpheroid('POINT(2.35 48.86)'), 6);
SELECT round(perimeterSpheroid('MULTIPOINT((10 10),(12 14),(-5 20))'), 6);
SELECT round(perimeterSpheroid('LINESTRING(0 0,10 10,20 5)'), 6);
SELECT round(perimeterSpheroid('MULTILINESTRING((0 30,10 35),(15 30,25 40))'), 6);
SELECT round(perimeterSpheroid('POLYGON EMPTY'), 6);
SELECT round(perimeterSpheroid('MULTIPOLYGON EMPTY'), 6);
SELECT round(perimeterSpheroid('POINT EMPTY'), 6);

-- The azimuth.
SELECT round(azimuthSpheroid('POINT(2.3522 48.8566)', 'POINT(-0.1276 51.5072)'), 9);
SELECT round(azimuthSpheroid('POINT(-0.1276 51.5072)', 'POINT(2.3522 48.8566)'), 9);
SELECT round(azimuthSpheroid('POINT(0 0)', 'POINT(0 10)'), 9);
SELECT round(azimuthSpheroid('POINT(0 0)', 'POINT(10 0)'), 9);
SELECT round(azimuthSpheroid('POINT(0 0)', 'POINT(0 -10)'), 9);
SELECT round(azimuthSpheroid('POINT(0 0)', 'POINT(-10 0)'), 9);
SELECT round(azimuthSpheroid('POINT(179 0)', 'POINT(-179 0)'), 9);
SELECT round(azimuthSpheroid('POINT(-120 -45)', 'POINT(100 60)'), 8);
SELECT round(azimuthSpheroid('POINT(30 60)', 'POINT(30 90)'), 9);
SELECT round(azimuthSpheroid('POINT(10 20)', 'POINT(10 20)'), 9);

-- The point at a distance in a direction.
SELECT asText(projectSpheroid('POINT(0 0)', 100000, radians(45)), 9);
SELECT asText(projectSpheroid('POINT(2.3522 48.8566)', 343000, 5.7), 9);
SELECT asText(projectSpheroid('POINT(0 0)', -100000, radians(45)), 9);
SELECT asText(projectSpheroid('POINT(179.5 0)', 100000, radians(90)), 9);
SELECT asText(projectSpheroid('POINT(10 89)', 300000, 0), 8);
SELECT asText(projectSpheroid('POINT(-120 -45)', 15000000, 1), 9);
SELECT asText(projectSpheroid('POINT(5 5)', 0, 1), 9);
SELECT asText(projectSpheroid('POINT(0 0)', 'POINT(1 1)', 100000), 9);
SELECT asText(projectSpheroid('POINT(2.3522 48.8566)', 'POINT(-0.1276 51.5072)', 50000), 9);
SELECT asText(projectSpheroid('POINT(2.3522 48.8566)', 'POINT(-0.1276 51.5072)', -50000), 9);
SELECT asText(projectSpheroid('POINT(2.3522 48.8566)', 'POINT(-0.1276 51.5072)', 0), 9);
SELECT asText(projectSpheroid('POINT(170 0)', 'POINT(179 0)', 500000), 9);

-- More points on the lines and the rings: no segment longer than the given length on the sphere.
SELECT asText(segmentizeSpherical('LINESTRING(0 0,0 10)', 300000), 9);
SELECT asText(segmentizeSpherical('LINESTRING(0 0,10 10,20 5)', 500000), 9);
SELECT asText(segmentizeSpherical('MULTILINESTRING((0 30,10 35),(15 30,25 40))', 400000), 9);
SELECT asText(segmentizeSpherical('POLYGON((0 0,10 0,10 10,0 0))', 500000), 9);
SELECT asText(segmentizeSpherical('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 2000000), 9);
SELECT asText(segmentizeSpherical('MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))', 800000), 9);
SELECT asText(segmentizeSpherical('LINESTRING(170 0,-170 0)', 600000), 9);
SELECT asText(segmentizeSpherical('LINESTRING(0 80,120 80)', 1000000), 9);
SELECT asText(segmentizeSpherical('LINESTRING(0 0,10 10,20 5)', 1000000000.0), 9);
SELECT asText(segmentizeSpherical('LINESTRING(0 0,10 10,20 5)', nan), 9);
SELECT asText(segmentizeSpherical('POINT(2.35 48.86)', 1), 9);
SELECT asText(segmentizeSpherical('MULTIPOINT((10 10),(12 14),(-5 20))', 1), 9);
SELECT asText(segmentizeSpherical('LINESTRING EMPTY', 1), 9);
SELECT asText(segmentizeSpherical('POLYGON EMPTY', 1), 9);

-- The point at a fraction of the length of a line.
SELECT asText(lineInterpolatePointSpheroid('LINESTRING(0 0,10 10,20 5)', 0), 9);
SELECT asText(lineInterpolatePointSpheroid('LINESTRING(0 0,10 10,20 5)', 0.25), 9);
SELECT asText(lineInterpolatePointSpheroid('LINESTRING(0 0,10 10,20 5)', 0.5), 8);
SELECT asText(lineInterpolatePointSpheroid('LINESTRING(0 0,10 10,20 5)', 0.8), 9);
SELECT asText(lineInterpolatePointSpheroid('LINESTRING(0 0,10 10,20 5)', 1), 9);
SELECT asText(lineInterpolatePointSpheroid('LINESTRING(-70 40,-30 55,0 50,30 60)', 0.6), 9);
SELECT asText(lineInterpolatePointSpheroid('LINESTRING(170 0,-170 20)', 0.5), 9);
SELECT asText(lineInterpolatePointSpheroid('LINESTRING EMPTY', 0.5), 9);
SELECT asText(lineInterpolatePointSpherical('LINESTRING(0 0,10 10,20 5)', 0), 9);
SELECT asText(lineInterpolatePointSpherical('LINESTRING(0 0,10 10,20 5)', 0.25), 9);
SELECT asText(lineInterpolatePointSpherical('LINESTRING(0 0,10 10,20 5)', 0.5), 9);
SELECT asText(lineInterpolatePointSpherical('LINESTRING(0 0,10 10,20 5)', 1), 9);
SELECT asText(lineInterpolatePointSpherical('LINESTRING(-70 40,-30 55,0 50,30 60)', 0.6), 6);
SELECT asText(lineInterpolatePointSpherical('LINESTRING EMPTY', 0.5), 9);

-- The points at the multiples of a fraction.
SELECT asText(lineInterpolatePointsSpheroid('LINESTRING(0 0,10 10,20 5)', 0.25), 7);
SELECT asText(lineInterpolatePointsSpheroid('LINESTRING(0 0,10 10,20 5)', 0.25, true), 7);
SELECT asText(lineInterpolatePointsSpheroid('LINESTRING(0 0,10 10,20 5)', 0.25, false), 9);
SELECT asText(lineInterpolatePointsSpheroid('LINESTRING(0 0,10 10,20 5)', 0.4), 9);
SELECT asText(lineInterpolatePointsSpheroid('LINESTRING(0 0,10 10,20 5)', 1), 9);
SELECT asText(lineInterpolatePointsSpheroid('LINESTRING(0 0,10 10,20 5)', 0), 9);
SELECT asText(lineInterpolatePointsSpheroid('LINESTRING(-70 40,-30 55,0 50,30 60)', 0.3), 9);
SELECT asText(lineInterpolatePointsSpheroid('LINESTRING EMPTY', 0.5), 9);
SELECT asText(lineInterpolatePointsSpherical('LINESTRING(0 0,10 10,20 5)', 0.25), 9);
SELECT asText(lineInterpolatePointsSpherical('LINESTRING(0 0,10 10,20 5)', 0.25, false), 9);
SELECT asText(lineInterpolatePointsSpherical('LINESTRING(-70 40,-30 55,0 50,30 60)', 0.3), 6);
SELECT asText(lineInterpolatePointsSpherical('LINESTRING EMPTY', 0.5, true), 9);

-- The fraction of the length of a line at which its point that is the nearest to a point is.
SELECT round(lineLocatePointSpheroid('LINESTRING(0 0,10 10)', 'POINT(5 0)'), 8);
SELECT round(lineLocatePointSpheroid('LINESTRING(0 0,10 10,20 5)', 'POINT(15 15)'), 9);
SELECT round(lineLocatePointSpheroid('LINESTRING(0 0,10 10,20 5)', 'POINT(-5 -5)'), 9);
SELECT round(lineLocatePointSpheroid('LINESTRING(0 0,10 10,20 5)', 'POINT(30 0)'), 9);
SELECT round(lineLocatePointSpheroid('LINESTRING(0 0,10 10,20 5)', 'POINT(10 10)'), 9);
SELECT round(lineLocatePointSpheroid('LINESTRING(-70 40,-30 55,0 50,30 60)', 'POINT(2.3522 48.8566)'), 9);
SELECT round(lineLocatePointSpheroid('LINESTRING EMPTY', 'POINT(2.3522 48.8566)'), 9);
SELECT round(lineLocatePointSpheroid('LINESTRING(0 0,10 10,20 5)', 'POINT EMPTY'), 9);

-- The part of a line between two fractions of its length.
SELECT asText(lineSubstringSpheroid('LINESTRING(0 0,10 10,20 5)', 0.25, 0.75), 9);
SELECT asText(lineSubstringSpheroid('LINESTRING(0 0,10 10,20 5)', 0, 1), 9);
SELECT asText(lineSubstringSpheroid('LINESTRING(0 0,10 10,20 5)', 0, 0.3), 9);
SELECT asText(lineSubstringSpheroid('LINESTRING(0 0,10 10,20 5)', 0.7, 1), 9);
SELECT asText(lineSubstringSpheroid('LINESTRING(0 0,10 10,20 5)', 0.5, 0.5), 8);
SELECT asText(lineSubstringSpheroid('LINESTRING(-70 40,-30 55,0 50,30 60)', 0.1, 0.9), 9);
SELECT asText(lineSubstringSpheroid('LINESTRING EMPTY', 0.1, 0.9), 9);

-- NULL arguments.
SELECT round(distanceSpheroid(CAST(NULL AS Nullable(String)), 'POINT(2.3522 48.8566)'), 6);
SELECT round(distanceSpheroid('POINT(2.3522 48.8566)', CAST(NULL AS Nullable(String))), 6);
SELECT round(ST_DistanceSpheroid(CAST(NULL AS Nullable(String)), 'POINT(2.3522 48.8566)'), 6);
SELECT round(distanceSpherical('POINT(2.3522 48.8566)', CAST(NULL AS Nullable(String))), 6);
SELECT round(distanceSpherical('POINT(2.3522 48.8566)', 'POINT(-0.1276 51.5072)', CAST(NULL AS Nullable(Float64))), 6);
SELECT round(ST_DistanceSphere(CAST(NULL AS Nullable(String)), 'POINT(-0.1276 51.5072)'), 6);
SELECT dWithinSpheroid(CAST(NULL AS Nullable(String)), 'POINT(2.3522 48.8566)', 1000);
SELECT dWithinSpheroid('POINT(2.3522 48.8566)', 'POINT(-0.1276 51.5072)', CAST(NULL AS Nullable(Float64)));
SELECT dWithinSpherical('POINT(2.3522 48.8566)', CAST(NULL AS Nullable(String)), 1000);
SELECT asText(closestPointSpheroid(CAST(NULL AS Nullable(String)), 'POINT(2.3522 48.8566)'), 9);
SELECT asText(closestPointSpherical('POINT(2.3522 48.8566)', CAST(NULL AS Nullable(String))), 9);
SELECT asText(shortestLineSpheroid('POINT(2.3522 48.8566)', CAST(NULL AS Nullable(String))), 9);
SELECT asText(shortestLineSpherical(CAST(NULL AS Nullable(String)), 'POINT(2.3522 48.8566)'), 9);
SELECT intersectsSpherical(CAST(NULL AS Nullable(String)), 'POINT(2.3522 48.8566)');
SELECT round(areaSpheroid(CAST(NULL AS Nullable(String))), 1);
SELECT round(perimeterSpheroid(CAST(NULL AS Nullable(String))), 6);
SELECT round(azimuthSpheroid('POINT(2.3522 48.8566)', CAST(NULL AS Nullable(String))), 9);
SELECT asText(projectSpheroid(CAST(NULL AS Nullable(String)), 1000, 1), 9);
SELECT asText(projectSpheroid('POINT(2.3522 48.8566)', CAST(NULL AS Nullable(Float64)), 1), 9);
SELECT asText(projectSpheroid('POINT(2.3522 48.8566)', CAST(NULL AS Nullable(String)), 1000), 9);
SELECT asText(segmentizeSpherical(CAST(NULL AS Nullable(String)), 1000), 9);
SELECT asText(segmentizeSpherical('LINESTRING(0 0,10 10,20 5)', CAST(NULL AS Nullable(Float64))), 9);
SELECT asText(lineInterpolatePointSpheroid(CAST(NULL AS Nullable(String)), 0.5), 9);
SELECT asText(lineInterpolatePointSpherical('LINESTRING(0 0,10 10,20 5)', CAST(NULL AS Nullable(Float64))), 9);
SELECT asText(lineInterpolatePointsSpheroid(CAST(NULL AS Nullable(String)), 0.5), 9);
SELECT asText(lineInterpolatePointsSpherical(CAST(NULL AS Nullable(String)), 0.5, true), 9);
SELECT round(lineLocatePointSpheroid('LINESTRING(0 0,10 10,20 5)', CAST(NULL AS Nullable(String))), 9);
SELECT asText(lineSubstringSpheroid(CAST(NULL AS Nullable(String)), 0.1, 0.9), 9);
SELECT asText(lineSubstringSpheroid('LINESTRING(0 0,10 10,20 5)', 0.1, CAST(NULL AS Nullable(Float64))), 9);

-- A constant polygon of 96 vertices and 400 points of a column: the constant is prepared once.
WITH 'POLYGON((41 20,42.1 22.1,41.8 24.2,40.7 26.1,39.8 28,39.6 30.1,39.9 32.4,40 34.8,39.1 36.8,36.7 37.8,33 37.7,28.9 36.6,25.3 35.3,22.9 34.8,22 35.6,22 37.9,22.2 41,21.9 44.1,20.9 46.3,19.3 47.4,17.4 47.8,15.6 48.3,13.9 49.5,12.1 51.6,10 54,7.7 55.6,5.3 55.4,3.4 53.2,2.2 49.3,1.6 44.9,1.2 41.2,0.6 39,-0.7 38.4,-2.6 38.9,-4.9 39.4,-6.9 39.3,-8.3 38.3,-9.2 36.8,-10.1 35.5,-11.8 34.6,-14.6 34.2,-18.3 34,-22.1 33.3,-24.7 31.8,-25.4 29.5,-24 26.8,-21 24.1,-17.6 21.8,-15 20,-13.8 18.4,-13.8 16.9,-14.2 15.2,-14.2 13.5,-13.4 12.1,-11.8 11,-10.2 10,-9.4 8.8,-9.9 6.7,-11.4 3.6,-13.2 -0.3,-14.3 -4.3,-14 -7.3,-12.1 -8.8,-9.2 -8.7,-5.8 -7.4,-2.9 -6.1,-0.5 -5.4,1.3 -5.6,3 -6.3,4.7 -6.6,6.6 -6,8.4 -4.2,10 -2,11.3 -0.3,12.6 -0.1,14.3 -1.7,16.6 -4.8,19.6 -8.1,22.7 -10.6,25.4 -11.2,27.3 -10,28.5 -7.7,29.2 -5,30 -2.8,31.3 -1.3,32.9 -0.1,34.3 1.4,34.8 3.5,33.9 6.2,31.9 9.2,29.7 11.8,28.3 13.8,28.6 15,30.9 15.8,34.5 16.8,38.3 18.1,41 20))' AS c, concat('POINT(', number % 20 * 13 - 125, ' ', intDiv(number, 20) * 8 - 76, ')') AS p SELECT round(sum(distanceSpheroid(c, p)), 1) FROM numbers(400);
WITH 'POLYGON((41 20,42.1 22.1,41.8 24.2,40.7 26.1,39.8 28,39.6 30.1,39.9 32.4,40 34.8,39.1 36.8,36.7 37.8,33 37.7,28.9 36.6,25.3 35.3,22.9 34.8,22 35.6,22 37.9,22.2 41,21.9 44.1,20.9 46.3,19.3 47.4,17.4 47.8,15.6 48.3,13.9 49.5,12.1 51.6,10 54,7.7 55.6,5.3 55.4,3.4 53.2,2.2 49.3,1.6 44.9,1.2 41.2,0.6 39,-0.7 38.4,-2.6 38.9,-4.9 39.4,-6.9 39.3,-8.3 38.3,-9.2 36.8,-10.1 35.5,-11.8 34.6,-14.6 34.2,-18.3 34,-22.1 33.3,-24.7 31.8,-25.4 29.5,-24 26.8,-21 24.1,-17.6 21.8,-15 20,-13.8 18.4,-13.8 16.9,-14.2 15.2,-14.2 13.5,-13.4 12.1,-11.8 11,-10.2 10,-9.4 8.8,-9.9 6.7,-11.4 3.6,-13.2 -0.3,-14.3 -4.3,-14 -7.3,-12.1 -8.8,-9.2 -8.7,-5.8 -7.4,-2.9 -6.1,-0.5 -5.4,1.3 -5.6,3 -6.3,4.7 -6.6,6.6 -6,8.4 -4.2,10 -2,11.3 -0.3,12.6 -0.1,14.3 -1.7,16.6 -4.8,19.6 -8.1,22.7 -10.6,25.4 -11.2,27.3 -10,28.5 -7.7,29.2 -5,30 -2.8,31.3 -1.3,32.9 -0.1,34.3 1.4,34.8 3.5,33.9 6.2,31.9 9.2,29.7 11.8,28.3 13.8,28.6 15,30.9 15.8,34.5 16.8,38.3 18.1,41 20))' AS c, concat('POINT(', number % 20 * 13 - 125, ' ', intDiv(number, 20) * 8 - 76, ')') AS p SELECT round(sum(distanceSpheroid(p, c)), 1) FROM numbers(400);
WITH 'POLYGON((41 20,42.1 22.1,41.8 24.2,40.7 26.1,39.8 28,39.6 30.1,39.9 32.4,40 34.8,39.1 36.8,36.7 37.8,33 37.7,28.9 36.6,25.3 35.3,22.9 34.8,22 35.6,22 37.9,22.2 41,21.9 44.1,20.9 46.3,19.3 47.4,17.4 47.8,15.6 48.3,13.9 49.5,12.1 51.6,10 54,7.7 55.6,5.3 55.4,3.4 53.2,2.2 49.3,1.6 44.9,1.2 41.2,0.6 39,-0.7 38.4,-2.6 38.9,-4.9 39.4,-6.9 39.3,-8.3 38.3,-9.2 36.8,-10.1 35.5,-11.8 34.6,-14.6 34.2,-18.3 34,-22.1 33.3,-24.7 31.8,-25.4 29.5,-24 26.8,-21 24.1,-17.6 21.8,-15 20,-13.8 18.4,-13.8 16.9,-14.2 15.2,-14.2 13.5,-13.4 12.1,-11.8 11,-10.2 10,-9.4 8.8,-9.9 6.7,-11.4 3.6,-13.2 -0.3,-14.3 -4.3,-14 -7.3,-12.1 -8.8,-9.2 -8.7,-5.8 -7.4,-2.9 -6.1,-0.5 -5.4,1.3 -5.6,3 -6.3,4.7 -6.6,6.6 -6,8.4 -4.2,10 -2,11.3 -0.3,12.6 -0.1,14.3 -1.7,16.6 -4.8,19.6 -8.1,22.7 -10.6,25.4 -11.2,27.3 -10,28.5 -7.7,29.2 -5,30 -2.8,31.3 -1.3,32.9 -0.1,34.3 1.4,34.8 3.5,33.9 6.2,31.9 9.2,29.7 11.8,28.3 13.8,28.6 15,30.9 15.8,34.5 16.8,38.3 18.1,41 20))' AS c, concat('POINT(', number % 20 * 13 - 125, ' ', intDiv(number, 20) * 8 - 76, ')') AS p SELECT round(sum(distanceSpherical(c, p)), 1) FROM numbers(400);
WITH 'POLYGON((41 20,42.1 22.1,41.8 24.2,40.7 26.1,39.8 28,39.6 30.1,39.9 32.4,40 34.8,39.1 36.8,36.7 37.8,33 37.7,28.9 36.6,25.3 35.3,22.9 34.8,22 35.6,22 37.9,22.2 41,21.9 44.1,20.9 46.3,19.3 47.4,17.4 47.8,15.6 48.3,13.9 49.5,12.1 51.6,10 54,7.7 55.6,5.3 55.4,3.4 53.2,2.2 49.3,1.6 44.9,1.2 41.2,0.6 39,-0.7 38.4,-2.6 38.9,-4.9 39.4,-6.9 39.3,-8.3 38.3,-9.2 36.8,-10.1 35.5,-11.8 34.6,-14.6 34.2,-18.3 34,-22.1 33.3,-24.7 31.8,-25.4 29.5,-24 26.8,-21 24.1,-17.6 21.8,-15 20,-13.8 18.4,-13.8 16.9,-14.2 15.2,-14.2 13.5,-13.4 12.1,-11.8 11,-10.2 10,-9.4 8.8,-9.9 6.7,-11.4 3.6,-13.2 -0.3,-14.3 -4.3,-14 -7.3,-12.1 -8.8,-9.2 -8.7,-5.8 -7.4,-2.9 -6.1,-0.5 -5.4,1.3 -5.6,3 -6.3,4.7 -6.6,6.6 -6,8.4 -4.2,10 -2,11.3 -0.3,12.6 -0.1,14.3 -1.7,16.6 -4.8,19.6 -8.1,22.7 -10.6,25.4 -11.2,27.3 -10,28.5 -7.7,29.2 -5,30 -2.8,31.3 -1.3,32.9 -0.1,34.3 1.4,34.8 3.5,33.9 6.2,31.9 9.2,29.7 11.8,28.3 13.8,28.6 15,30.9 15.8,34.5 16.8,38.3 18.1,41 20))' AS c, concat('POINT(', number % 20 * 13 - 125, ' ', intDiv(number, 20) * 8 - 76, ')') AS p SELECT sum(dWithinSpheroid(p, c, 1500000)) FROM numbers(400);
WITH 'POLYGON((41 20,42.1 22.1,41.8 24.2,40.7 26.1,39.8 28,39.6 30.1,39.9 32.4,40 34.8,39.1 36.8,36.7 37.8,33 37.7,28.9 36.6,25.3 35.3,22.9 34.8,22 35.6,22 37.9,22.2 41,21.9 44.1,20.9 46.3,19.3 47.4,17.4 47.8,15.6 48.3,13.9 49.5,12.1 51.6,10 54,7.7 55.6,5.3 55.4,3.4 53.2,2.2 49.3,1.6 44.9,1.2 41.2,0.6 39,-0.7 38.4,-2.6 38.9,-4.9 39.4,-6.9 39.3,-8.3 38.3,-9.2 36.8,-10.1 35.5,-11.8 34.6,-14.6 34.2,-18.3 34,-22.1 33.3,-24.7 31.8,-25.4 29.5,-24 26.8,-21 24.1,-17.6 21.8,-15 20,-13.8 18.4,-13.8 16.9,-14.2 15.2,-14.2 13.5,-13.4 12.1,-11.8 11,-10.2 10,-9.4 8.8,-9.9 6.7,-11.4 3.6,-13.2 -0.3,-14.3 -4.3,-14 -7.3,-12.1 -8.8,-9.2 -8.7,-5.8 -7.4,-2.9 -6.1,-0.5 -5.4,1.3 -5.6,3 -6.3,4.7 -6.6,6.6 -6,8.4 -4.2,10 -2,11.3 -0.3,12.6 -0.1,14.3 -1.7,16.6 -4.8,19.6 -8.1,22.7 -10.6,25.4 -11.2,27.3 -10,28.5 -7.7,29.2 -5,30 -2.8,31.3 -1.3,32.9 -0.1,34.3 1.4,34.8 3.5,33.9 6.2,31.9 9.2,29.7 11.8,28.3 13.8,28.6 15,30.9 15.8,34.5 16.8,38.3 18.1,41 20))' AS c, concat('POINT(', number % 20 * 13 - 125, ' ', intDiv(number, 20) * 8 - 76, ')') AS p SELECT sum(dWithinSpherical(c, p, 4000000)) FROM numbers(400);
WITH 'POLYGON((41 20,42.1 22.1,41.8 24.2,40.7 26.1,39.8 28,39.6 30.1,39.9 32.4,40 34.8,39.1 36.8,36.7 37.8,33 37.7,28.9 36.6,25.3 35.3,22.9 34.8,22 35.6,22 37.9,22.2 41,21.9 44.1,20.9 46.3,19.3 47.4,17.4 47.8,15.6 48.3,13.9 49.5,12.1 51.6,10 54,7.7 55.6,5.3 55.4,3.4 53.2,2.2 49.3,1.6 44.9,1.2 41.2,0.6 39,-0.7 38.4,-2.6 38.9,-4.9 39.4,-6.9 39.3,-8.3 38.3,-9.2 36.8,-10.1 35.5,-11.8 34.6,-14.6 34.2,-18.3 34,-22.1 33.3,-24.7 31.8,-25.4 29.5,-24 26.8,-21 24.1,-17.6 21.8,-15 20,-13.8 18.4,-13.8 16.9,-14.2 15.2,-14.2 13.5,-13.4 12.1,-11.8 11,-10.2 10,-9.4 8.8,-9.9 6.7,-11.4 3.6,-13.2 -0.3,-14.3 -4.3,-14 -7.3,-12.1 -8.8,-9.2 -8.7,-5.8 -7.4,-2.9 -6.1,-0.5 -5.4,1.3 -5.6,3 -6.3,4.7 -6.6,6.6 -6,8.4 -4.2,10 -2,11.3 -0.3,12.6 -0.1,14.3 -1.7,16.6 -4.8,19.6 -8.1,22.7 -10.6,25.4 -11.2,27.3 -10,28.5 -7.7,29.2 -5,30 -2.8,31.3 -1.3,32.9 -0.1,34.3 1.4,34.8 3.5,33.9 6.2,31.9 9.2,29.7 11.8,28.3 13.8,28.6 15,30.9 15.8,34.5 16.8,38.3 18.1,41 20))' AS c, concat('POINT(', number % 20 * 13 - 125, ' ', intDiv(number, 20) * 8 - 76, ')') AS p SELECT sum(intersectsSpherical(c, p)) FROM numbers(400);
WITH 'POLYGON((41 20,42.1 22.1,41.8 24.2,40.7 26.1,39.8 28,39.6 30.1,39.9 32.4,40 34.8,39.1 36.8,36.7 37.8,33 37.7,28.9 36.6,25.3 35.3,22.9 34.8,22 35.6,22 37.9,22.2 41,21.9 44.1,20.9 46.3,19.3 47.4,17.4 47.8,15.6 48.3,13.9 49.5,12.1 51.6,10 54,7.7 55.6,5.3 55.4,3.4 53.2,2.2 49.3,1.6 44.9,1.2 41.2,0.6 39,-0.7 38.4,-2.6 38.9,-4.9 39.4,-6.9 39.3,-8.3 38.3,-9.2 36.8,-10.1 35.5,-11.8 34.6,-14.6 34.2,-18.3 34,-22.1 33.3,-24.7 31.8,-25.4 29.5,-24 26.8,-21 24.1,-17.6 21.8,-15 20,-13.8 18.4,-13.8 16.9,-14.2 15.2,-14.2 13.5,-13.4 12.1,-11.8 11,-10.2 10,-9.4 8.8,-9.9 6.7,-11.4 3.6,-13.2 -0.3,-14.3 -4.3,-14 -7.3,-12.1 -8.8,-9.2 -8.7,-5.8 -7.4,-2.9 -6.1,-0.5 -5.4,1.3 -5.6,3 -6.3,4.7 -6.6,6.6 -6,8.4 -4.2,10 -2,11.3 -0.3,12.6 -0.1,14.3 -1.7,16.6 -4.8,19.6 -8.1,22.7 -10.6,25.4 -11.2,27.3 -10,28.5 -7.7,29.2 -5,30 -2.8,31.3 -1.3,32.9 -0.1,34.3 1.4,34.8 3.5,33.9 6.2,31.9 9.2,29.7 11.8,28.3 13.8,28.6 15,30.9 15.8,34.5 16.8,38.3 18.1,41 20))' AS c, concat('POINT(', number % 20 * 13 - 125, ' ', intDiv(number, 20) * 8 - 76, ')') AS p SELECT round(sum(distanceSpherical(closestPointSpherical(c, p), 'POINT(0 0)')), 1) FROM numbers(400);

-- The second part: ClickHouse only.

-- The same sums when the polygon is not a constant: the results do not depend on what is prepared.
WITH materialize('POLYGON((41 20,42.1 22.1,41.8 24.2,40.7 26.1,39.8 28,39.6 30.1,39.9 32.4,40 34.8,39.1 36.8,36.7 37.8,33 37.7,28.9 36.6,25.3 35.3,22.9 34.8,22 35.6,22 37.9,22.2 41,21.9 44.1,20.9 46.3,19.3 47.4,17.4 47.8,15.6 48.3,13.9 49.5,12.1 51.6,10 54,7.7 55.6,5.3 55.4,3.4 53.2,2.2 49.3,1.6 44.9,1.2 41.2,0.6 39,-0.7 38.4,-2.6 38.9,-4.9 39.4,-6.9 39.3,-8.3 38.3,-9.2 36.8,-10.1 35.5,-11.8 34.6,-14.6 34.2,-18.3 34,-22.1 33.3,-24.7 31.8,-25.4 29.5,-24 26.8,-21 24.1,-17.6 21.8,-15 20,-13.8 18.4,-13.8 16.9,-14.2 15.2,-14.2 13.5,-13.4 12.1,-11.8 11,-10.2 10,-9.4 8.8,-9.9 6.7,-11.4 3.6,-13.2 -0.3,-14.3 -4.3,-14 -7.3,-12.1 -8.8,-9.2 -8.7,-5.8 -7.4,-2.9 -6.1,-0.5 -5.4,1.3 -5.6,3 -6.3,4.7 -6.6,6.6 -6,8.4 -4.2,10 -2,11.3 -0.3,12.6 -0.1,14.3 -1.7,16.6 -4.8,19.6 -8.1,22.7 -10.6,25.4 -11.2,27.3 -10,28.5 -7.7,29.2 -5,30 -2.8,31.3 -1.3,32.9 -0.1,34.3 1.4,34.8 3.5,33.9 6.2,31.9 9.2,29.7 11.8,28.3 13.8,28.6 15,30.9 15.8,34.5 16.8,38.3 18.1,41 20))') AS c, concat('POINT(', number % 20 * 13 - 125, ' ', intDiv(number, 20) * 8 - 76, ')') AS p SELECT round(sum(distanceSpheroid(c, p)), 1) FROM numbers(400);
WITH materialize('POLYGON((41 20,42.1 22.1,41.8 24.2,40.7 26.1,39.8 28,39.6 30.1,39.9 32.4,40 34.8,39.1 36.8,36.7 37.8,33 37.7,28.9 36.6,25.3 35.3,22.9 34.8,22 35.6,22 37.9,22.2 41,21.9 44.1,20.9 46.3,19.3 47.4,17.4 47.8,15.6 48.3,13.9 49.5,12.1 51.6,10 54,7.7 55.6,5.3 55.4,3.4 53.2,2.2 49.3,1.6 44.9,1.2 41.2,0.6 39,-0.7 38.4,-2.6 38.9,-4.9 39.4,-6.9 39.3,-8.3 38.3,-9.2 36.8,-10.1 35.5,-11.8 34.6,-14.6 34.2,-18.3 34,-22.1 33.3,-24.7 31.8,-25.4 29.5,-24 26.8,-21 24.1,-17.6 21.8,-15 20,-13.8 18.4,-13.8 16.9,-14.2 15.2,-14.2 13.5,-13.4 12.1,-11.8 11,-10.2 10,-9.4 8.8,-9.9 6.7,-11.4 3.6,-13.2 -0.3,-14.3 -4.3,-14 -7.3,-12.1 -8.8,-9.2 -8.7,-5.8 -7.4,-2.9 -6.1,-0.5 -5.4,1.3 -5.6,3 -6.3,4.7 -6.6,6.6 -6,8.4 -4.2,10 -2,11.3 -0.3,12.6 -0.1,14.3 -1.7,16.6 -4.8,19.6 -8.1,22.7 -10.6,25.4 -11.2,27.3 -10,28.5 -7.7,29.2 -5,30 -2.8,31.3 -1.3,32.9 -0.1,34.3 1.4,34.8 3.5,33.9 6.2,31.9 9.2,29.7 11.8,28.3 13.8,28.6 15,30.9 15.8,34.5 16.8,38.3 18.1,41 20))') AS c, concat('POINT(', number % 20 * 13 - 125, ' ', intDiv(number, 20) * 8 - 76, ')') AS p SELECT sum(intersectsSpherical(p, c)) FROM numbers(400);

-- The types of the results: for values of geometry data types, for strings, for values of `Geometry`.
SELECT toTypeName(distanceSpheroid(readWKTPolygon('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), readWKTPoint('POINT(2.3522 48.8566)'))), toTypeName(distanceSpheroid('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'POINT(2.3522 48.8566)')), toTypeName(distanceSpheroid(readWKT('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), readWKT('POINT(2.3522 48.8566)')));
SELECT toTypeName(ST_DistanceSpheroid(readWKTPolygon('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), readWKTPoint('POINT(2.3522 48.8566)'))), toTypeName(ST_DistanceSpheroid('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'POINT(2.3522 48.8566)')), toTypeName(ST_DistanceSpheroid(readWKT('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), readWKT('POINT(2.3522 48.8566)')));
SELECT toTypeName(distanceSpherical(readWKTPolygon('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), readWKTPoint('POINT(2.3522 48.8566)'))), toTypeName(distanceSpherical('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'POINT(2.3522 48.8566)')), toTypeName(distanceSpherical(readWKT('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), readWKT('POINT(2.3522 48.8566)')));
SELECT toTypeName(distanceSpherical(readWKTPolygon('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), readWKTPoint('POINT(2.3522 48.8566)'), 1)), toTypeName(distanceSpherical('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'POINT(2.3522 48.8566)', 1)), toTypeName(distanceSpherical(readWKT('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), readWKT('POINT(2.3522 48.8566)'), 1));
SELECT toTypeName(ST_DistanceSphere(readWKTPolygon('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), readWKTPoint('POINT(2.3522 48.8566)'))), toTypeName(ST_DistanceSphere('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'POINT(2.3522 48.8566)')), toTypeName(ST_DistanceSphere(readWKT('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), readWKT('POINT(2.3522 48.8566)')));
SELECT toTypeName(dWithinSpheroid(readWKTPolygon('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), readWKTPoint('POINT(2.3522 48.8566)'), 1000)), toTypeName(dWithinSpheroid('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'POINT(2.3522 48.8566)', 1000)), toTypeName(dWithinSpheroid(readWKT('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), readWKT('POINT(2.3522 48.8566)'), 1000));
SELECT toTypeName(dWithinSpherical(readWKTPolygon('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), readWKTPoint('POINT(2.3522 48.8566)'), 1000)), toTypeName(dWithinSpherical('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'POINT(2.3522 48.8566)', 1000)), toTypeName(dWithinSpherical(readWKT('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), readWKT('POINT(2.3522 48.8566)'), 1000));
SELECT toTypeName(intersectsSpherical(readWKTPolygon('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), readWKTPoint('POINT(2.3522 48.8566)'))), toTypeName(intersectsSpherical('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'POINT(2.3522 48.8566)')), toTypeName(intersectsSpherical(readWKT('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), readWKT('POINT(2.3522 48.8566)')));
SELECT toTypeName(closestPointSpheroid(readWKTPolygon('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), readWKTPoint('POINT(2.3522 48.8566)'))), toTypeName(closestPointSpheroid('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'POINT(2.3522 48.8566)')), toTypeName(closestPointSpheroid(readWKT('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), readWKT('POINT(2.3522 48.8566)')));
SELECT toTypeName(closestPointSpherical(readWKTPolygon('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), readWKTPoint('POINT(2.3522 48.8566)'))), toTypeName(closestPointSpherical('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'POINT(2.3522 48.8566)')), toTypeName(closestPointSpherical(readWKT('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), readWKT('POINT(2.3522 48.8566)')));
SELECT toTypeName(shortestLineSpheroid(readWKTPolygon('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), readWKTPoint('POINT(2.3522 48.8566)'))), toTypeName(shortestLineSpheroid('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'POINT(2.3522 48.8566)')), toTypeName(shortestLineSpheroid(readWKT('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), readWKT('POINT(2.3522 48.8566)')));
SELECT toTypeName(shortestLineSpherical(readWKTPolygon('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), readWKTPoint('POINT(2.3522 48.8566)'))), toTypeName(shortestLineSpherical('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'POINT(2.3522 48.8566)')), toTypeName(shortestLineSpherical(readWKT('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), readWKT('POINT(2.3522 48.8566)')));
SELECT toTypeName(areaSpheroid(readWKTPolygon('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'))), toTypeName(areaSpheroid('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))')), toTypeName(areaSpheroid(readWKT('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))')));
SELECT toTypeName(perimeterSpheroid(readWKTPolygon('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'))), toTypeName(perimeterSpheroid('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))')), toTypeName(perimeterSpheroid(readWKT('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))')));
SELECT toTypeName(azimuthSpheroid(readWKTPoint('POINT(2.3522 48.8566)'), readWKTPoint('POINT(-0.1276 51.5072)'))), toTypeName(azimuthSpheroid('POINT(2.3522 48.8566)', 'POINT(-0.1276 51.5072)')), toTypeName(azimuthSpheroid(readWKT('POINT(2.3522 48.8566)'), readWKT('POINT(-0.1276 51.5072)')));
SELECT toTypeName(projectSpheroid(readWKTPoint('POINT(2.3522 48.8566)'), 1000, 1)), toTypeName(projectSpheroid('POINT(2.3522 48.8566)', 1000, 1)), toTypeName(projectSpheroid(readWKT('POINT(2.3522 48.8566)'), 1000, 1));
SELECT toTypeName(projectSpheroid(readWKTPoint('POINT(2.3522 48.8566)'), readWKTPoint('POINT(-0.1276 51.5072)'), 1000)), toTypeName(projectSpheroid('POINT(2.3522 48.8566)', 'POINT(-0.1276 51.5072)', 1000)), toTypeName(projectSpheroid(readWKT('POINT(2.3522 48.8566)'), readWKT('POINT(-0.1276 51.5072)'), 1000));
SELECT toTypeName(lineInterpolatePointSpheroid(readWKTLineString('LINESTRING(0 0,10 10,20 5)'), 0.5)), toTypeName(lineInterpolatePointSpheroid('LINESTRING(0 0,10 10,20 5)', 0.5)), toTypeName(lineInterpolatePointSpheroid(readWKT('LINESTRING(0 0,10 10,20 5)'), 0.5));
SELECT toTypeName(lineInterpolatePointSpherical(readWKTLineString('LINESTRING(0 0,10 10,20 5)'), 0.5)), toTypeName(lineInterpolatePointSpherical('LINESTRING(0 0,10 10,20 5)', 0.5)), toTypeName(lineInterpolatePointSpherical(readWKT('LINESTRING(0 0,10 10,20 5)'), 0.5));
SELECT toTypeName(lineInterpolatePointsSpheroid(readWKTLineString('LINESTRING(0 0,10 10,20 5)'), 0.5)), toTypeName(lineInterpolatePointsSpheroid('LINESTRING(0 0,10 10,20 5)', 0.5)), toTypeName(lineInterpolatePointsSpheroid(readWKT('LINESTRING(0 0,10 10,20 5)'), 0.5));
SELECT toTypeName(lineInterpolatePointsSpheroid(readWKTLineString('LINESTRING(0 0,10 10,20 5)'), 0.5, false)), toTypeName(lineInterpolatePointsSpheroid('LINESTRING(0 0,10 10,20 5)', 0.5, false)), toTypeName(lineInterpolatePointsSpheroid(readWKT('LINESTRING(0 0,10 10,20 5)'), 0.5, false));
SELECT toTypeName(lineInterpolatePointsSpherical(readWKTLineString('LINESTRING(0 0,10 10,20 5)'), 0.5)), toTypeName(lineInterpolatePointsSpherical('LINESTRING(0 0,10 10,20 5)', 0.5)), toTypeName(lineInterpolatePointsSpherical(readWKT('LINESTRING(0 0,10 10,20 5)'), 0.5));
SELECT toTypeName(lineInterpolatePointsSpherical(readWKTLineString('LINESTRING(0 0,10 10,20 5)'), 0.5, true)), toTypeName(lineInterpolatePointsSpherical('LINESTRING(0 0,10 10,20 5)', 0.5, true)), toTypeName(lineInterpolatePointsSpherical(readWKT('LINESTRING(0 0,10 10,20 5)'), 0.5, true));
SELECT toTypeName(lineLocatePointSpheroid(readWKTLineString('LINESTRING(0 0,10 10,20 5)'), readWKTPoint('POINT(2.3522 48.8566)'))), toTypeName(lineLocatePointSpheroid('LINESTRING(0 0,10 10,20 5)', 'POINT(2.3522 48.8566)')), toTypeName(lineLocatePointSpheroid(readWKT('LINESTRING(0 0,10 10,20 5)'), readWKT('POINT(2.3522 48.8566)')));
SELECT toTypeName(lineLocatePointSpherical(readWKTLineString('LINESTRING(0 0,10 10,20 5)'), readWKTPoint('POINT(2.3522 48.8566)'))), toTypeName(lineLocatePointSpherical('LINESTRING(0 0,10 10,20 5)', 'POINT(2.3522 48.8566)')), toTypeName(lineLocatePointSpherical(readWKT('LINESTRING(0 0,10 10,20 5)'), readWKT('POINT(2.3522 48.8566)')));
SELECT toTypeName(lineSubstringSpheroid(readWKTLineString('LINESTRING(0 0,10 10,20 5)'), 0.25, 0.75)), toTypeName(lineSubstringSpheroid('LINESTRING(0 0,10 10,20 5)', 0.25, 0.75)), toTypeName(lineSubstringSpheroid(readWKT('LINESTRING(0 0,10 10,20 5)'), 0.25, 0.75));

-- `segmentizeSpherical` returns the type of its argument.
SELECT toTypeName(segmentizeSpherical(readWKTPoint('POINT(2.35 48.86)'), 1000000)), toTypeName(segmentizeSpherical('POINT(2.35 48.86)', 1000000)), toTypeName(segmentizeSpherical(readWKT('POINT(2.35 48.86)'), 1000000));
SELECT toTypeName(segmentizeSpherical(readWKTMultiPoint('MULTIPOINT((10 10),(12 14),(-5 20))'), 1000000)), toTypeName(segmentizeSpherical('MULTIPOINT((10 10),(12 14),(-5 20))', 1000000)), toTypeName(segmentizeSpherical(readWKT('MULTIPOINT((10 10),(12 14),(-5 20))'), 1000000));
SELECT toTypeName(segmentizeSpherical(readWKTLineString('LINESTRING(0 0,10 10,20 5)'), 1000000)), toTypeName(segmentizeSpherical('LINESTRING(0 0,10 10,20 5)', 1000000)), toTypeName(segmentizeSpherical(readWKT('LINESTRING(0 0,10 10,20 5)'), 1000000));
SELECT toTypeName(segmentizeSpherical(readWKTMultiLineString('MULTILINESTRING((0 30,10 35),(15 30,25 40))'), 1000000)), toTypeName(segmentizeSpherical('MULTILINESTRING((0 30,10 35),(15 30,25 40))', 1000000)), toTypeName(segmentizeSpherical(readWKT('MULTILINESTRING((0 30,10 35),(15 30,25 40))'), 1000000));
SELECT toTypeName(segmentizeSpherical(readWKTPolygon('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), 1000000)), toTypeName(segmentizeSpherical('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 1000000)), toTypeName(segmentizeSpherical(readWKT('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), 1000000));
SELECT toTypeName(segmentizeSpherical(readWKTMultiPolygon('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))'), 1000000)), toTypeName(segmentizeSpherical('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 1000000)), toTypeName(segmentizeSpherical(readWKT('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))'), 1000000));
SELECT toTypeName(segmentizeSpherical(CAST([(0, 0), (10, 0), (10, 10)] AS Ring), 500000));

-- Values of the geometry data types and of `Geometry` give what the strings give.
SELECT round(distanceSpheroid(readWKTPolygon('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), readWKTLineString('LINESTRING(-10 40,5 45,20 50)')), 6), round(distanceSpheroid('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'LINESTRING(-10 40,5 45,20 50)'), 6), round(distanceSpheroid(readWKT('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), readWKT('LINESTRING(-10 40,5 45,20 50)')), 6);
SELECT round(distanceSpherical(readWKTMultiPolygon('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))'), readWKTMultiPoint('MULTIPOINT((27 27),(-20 5),(60 30))')), 6), round(distanceSpherical('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 'MULTIPOINT((27 27),(-20 5),(60 30))'), 6), round(distanceSpherical(readWKT('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))'), readWKT('MULTIPOINT((27 27),(-20 5),(60 30))')), 6);
SELECT round(distanceSpherical(readWKTMultiLineString('MULTILINESTRING((0 30,10 35),(15 30,25 40))'), readWKTPoint('POINT(-0.13 51.51)'), 1000), 6), round(distanceSpherical('MULTILINESTRING((0 30,10 35),(15 30,25 40))', 'POINT(-0.13 51.51)', 1000), 6), round(distanceSpherical(readWKT('MULTILINESTRING((0 30,10 35),(15 30,25 40))'), readWKT('POINT(-0.13 51.51)'), 1000), 6);
SELECT dWithinSpheroid(readWKTPolygon('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), readWKTLineString('LINESTRING(-10 40,5 45,20 50)'), 3000000), dWithinSpheroid('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'LINESTRING(-10 40,5 45,20 50)', 3000000), dWithinSpheroid(readWKT('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), readWKT('LINESTRING(-10 40,5 45,20 50)'), 3000000);
SELECT dWithinSpherical(readWKTLineString('LINESTRING(0 0,10 10,20 5)'), readWKTMultiLineString('MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))'), 3000000), dWithinSpherical('LINESTRING(0 0,10 10,20 5)', 'MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))', 3000000), dWithinSpherical(readWKT('LINESTRING(0 0,10 10,20 5)'), readWKT('MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))'), 3000000);
SELECT intersectsSpherical(readWKTPolygon('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), readWKTLineString('LINESTRING(0 25,50 25)')), intersectsSpherical('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'LINESTRING(0 25,50 25)'), intersectsSpherical(readWKT('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), readWKT('LINESTRING(0 25,50 25)'));
SELECT asText(closestPointSpheroid(readWKTPolygon('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), readWKTPoint('POINT(-0.13 51.51)')), 9), asText(closestPointSpheroid('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'POINT(-0.13 51.51)'), 9), asText(closestPointSpheroid(readWKT('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), readWKT('POINT(-0.13 51.51)')), 9);
SELECT asText(closestPointSpherical(readWKTMultiPoint('MULTIPOINT((10 10),(12 14),(-5 20))'), readWKTMultiPolygon('MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))')), 9), asText(closestPointSpherical('MULTIPOINT((10 10),(12 14),(-5 20))', 'MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))'), 9), asText(closestPointSpherical(readWKT('MULTIPOINT((10 10),(12 14),(-5 20))'), readWKT('MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))')), 9);
SELECT asText(shortestLineSpheroid(readWKTLineString('LINESTRING(0 0,10 10,20 5)'), readWKTPolygon('POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))')), 9), asText(shortestLineSpheroid('LINESTRING(0 0,10 10,20 5)', 'POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))'), 9), asText(shortestLineSpheroid(readWKT('LINESTRING(0 0,10 10,20 5)'), readWKT('POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))')), 9);
SELECT asText(shortestLineSpherical(readWKTMultiLineString('MULTILINESTRING((0 30,10 35),(15 30,25 40))'), readWKTLineString('LINESTRING(-10 40,5 45,20 50)')), 9), asText(shortestLineSpherical('MULTILINESTRING((0 30,10 35),(15 30,25 40))', 'LINESTRING(-10 40,5 45,20 50)'), 9), asText(shortestLineSpherical(readWKT('MULTILINESTRING((0 30,10 35),(15 30,25 40))'), readWKT('LINESTRING(-10 40,5 45,20 50)')), 9);
SELECT round(areaSpheroid(readWKTMultiPolygon('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))')), 1), round(areaSpheroid('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))'), 1), round(areaSpheroid(readWKT('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))')), 1);
SELECT round(perimeterSpheroid(readWKTPolygon('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))')), 6), round(perimeterSpheroid('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), 6), round(perimeterSpheroid(readWKT('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))')), 6);
SELECT round(azimuthSpheroid(readWKTPoint('POINT(2.3522 48.8566)'), readWKTPoint('POINT(-0.1276 51.5072)')), 9), round(azimuthSpheroid('POINT(2.3522 48.8566)', 'POINT(-0.1276 51.5072)'), 9), round(azimuthSpheroid(readWKT('POINT(2.3522 48.8566)'), readWKT('POINT(-0.1276 51.5072)')), 9);
SELECT asText(projectSpheroid(readWKTPoint('POINT(2.3522 48.8566)'), 343000, 5.7), 9), asText(projectSpheroid('POINT(2.3522 48.8566)', 343000, 5.7), 9), asText(projectSpheroid(readWKT('POINT(2.3522 48.8566)'), 343000, 5.7), 9);
SELECT asText(projectSpheroid(readWKTPoint('POINT(2.3522 48.8566)'), readWKTPoint('POINT(-0.1276 51.5072)'), 50000), 9), asText(projectSpheroid('POINT(2.3522 48.8566)', 'POINT(-0.1276 51.5072)', 50000), 9), asText(projectSpheroid(readWKT('POINT(2.3522 48.8566)'), readWKT('POINT(-0.1276 51.5072)'), 50000), 9);
SELECT asText(segmentizeSpherical(readWKTMultiPolygon('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))'), 2000000), 6), asText(segmentizeSpherical('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 2000000), 6), asText(segmentizeSpherical(readWKT('MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))'), 2000000), 6);
SELECT asText(lineInterpolatePointSpheroid(readWKTLineString('LINESTRING(0 0,10 10,20 5)'), 0.25), 9), asText(lineInterpolatePointSpheroid('LINESTRING(0 0,10 10,20 5)', 0.25), 9), asText(lineInterpolatePointSpheroid(readWKT('LINESTRING(0 0,10 10,20 5)'), 0.25), 9);
SELECT asText(lineInterpolatePointSpherical(readWKTLineString('LINESTRING(0 0,10 10,20 5)'), 0.25), 9), asText(lineInterpolatePointSpherical('LINESTRING(0 0,10 10,20 5)', 0.25), 9), asText(lineInterpolatePointSpherical(readWKT('LINESTRING(0 0,10 10,20 5)'), 0.25), 9);
SELECT asText(lineInterpolatePointsSpheroid(readWKTLineString('LINESTRING(0 0,10 10,20 5)'), 0.4), 9), asText(lineInterpolatePointsSpheroid('LINESTRING(0 0,10 10,20 5)', 0.4), 9), asText(lineInterpolatePointsSpheroid(readWKT('LINESTRING(0 0,10 10,20 5)'), 0.4), 9);
SELECT asText(lineInterpolatePointsSpherical(readWKTLineString('LINESTRING(0 0,10 10,20 5)'), 0.4, false), 8), asText(lineInterpolatePointsSpherical('LINESTRING(0 0,10 10,20 5)', 0.4, false), 8), asText(lineInterpolatePointsSpherical(readWKT('LINESTRING(0 0,10 10,20 5)'), 0.4, false), 8);
SELECT round(lineLocatePointSpheroid(readWKTLineString('LINESTRING(0 0,10 10,20 5)'), readWKTPoint('POINT(15 15)')), 9), round(lineLocatePointSpheroid('LINESTRING(0 0,10 10,20 5)', 'POINT(15 15)'), 9), round(lineLocatePointSpheroid(readWKT('LINESTRING(0 0,10 10,20 5)'), readWKT('POINT(15 15)')), 9);
SELECT round(lineLocatePointSpherical(readWKTLineString('LINESTRING(0 0,10 10,20 5)'), readWKTPoint('POINT(15 15)')), 9), round(lineLocatePointSpherical('LINESTRING(0 0,10 10,20 5)', 'POINT(15 15)'), 9), round(lineLocatePointSpherical(readWKT('LINESTRING(0 0,10 10,20 5)'), readWKT('POINT(15 15)')), 9);
SELECT asText(lineSubstringSpheroid(readWKTLineString('LINESTRING(0 0,10 10,20 5)'), 0.25, 0.75), 9), asText(lineSubstringSpheroid('LINESTRING(0 0,10 10,20 5)', 0.25, 0.75), 9), asText(lineSubstringSpheroid(readWKT('LINESTRING(0 0,10 10,20 5)'), 0.25, 0.75), 9);

-- A `Ring` is a polygon without holes; it is closed if its last point is not the first one.
SELECT round(areaSpheroid(CAST([(0, 0), (10, 0), (10, 10)] AS Ring)), 1), round(areaSpheroid('POLYGON((0 0,10 0,10 10,0 0))'), 1);
SELECT round(perimeterSpheroid(CAST([(0, 0), (10, 0), (10, 10)] AS Ring)), 6), round(perimeterSpheroid('POLYGON((0 0,10 0,10 10,0 0))'), 6);
SELECT round(distanceSpheroid(CAST([(0, 0), (10, 0), (10, 10)] AS Ring), readWKTPoint('POINT(20 20)')), 6), round(distanceSpherical(readWKTPoint('POINT(5 2)'), CAST([(0, 0), (10, 0), (10, 10)] AS Ring)), 6);
SELECT intersectsSpherical(CAST([(0, 0), (10, 0), (10, 10)] AS Ring), readWKTPoint('POINT(5 2)')), dWithinSpheroid(CAST([(0, 0), (10, 0), (10, 10)] AS Ring), readWKTPoint('POINT(20 20)'), 1000000);
SELECT asText(closestPointSpheroid(CAST([(0, 0), (10, 0), (10, 10)] AS Ring), readWKTPoint('POINT(20 20)')), 9), asText(shortestLineSpherical(readWKTPoint('POINT(20 0)'), CAST([(0, 0), (10, 0), (10, 10)] AS Ring)), 9);
SELECT asText(segmentizeSpherical(CAST([(0, 0), (10, 0), (10, 10)] AS Ring), 500000), 9);

-- Values of the data types that are built in the query.
SELECT round(distanceSpheroid(CAST((2.35, 48.86) AS Point), CAST((-0.13, 51.51) AS Point)), 6), round(distanceSpherical(CAST((-0.13, 51.51) AS Point), CAST((2.35, 48.86) AS Point)), 6);
SELECT round(distanceSpheroid(CAST([(0, 0), (10, 10), (20, 5)] AS LineString), CAST((2.35, 48.86) AS Point)), 6), round(lineLocatePointSpheroid(CAST([(0, 0), (10, 10), (20, 5)] AS LineString), CAST((15, 15) AS Point)), 9);
SELECT round(azimuthSpheroid(CAST((0, 0) AS Point), CAST((10, 0) AS Point)), 9), asText(projectSpheroid(CAST((0, 0) AS Point), 100000, 2), 9);
SELECT asText(lineInterpolatePointSpheroid(CAST([(0, 0), (10, 10), (20, 5)] AS LineString), 0.75), 9), asText(lineSubstringSpheroid(CAST([(0, 0), (10, 10), (20, 5)] AS LineString), 0.5, 1), 8);

-- With the geometry data types the result is not Nullable: NaN, an empty point and an empty line instead of NULL.
SELECT round(distanceSpheroid(CAST((nan, nan) AS Point), CAST((1, 1) AS Point)), 6), round(distanceSpherical(CAST((1, 1) AS Point), CAST([] AS LineString)), 6), round(distanceSpherical(CAST((1, 1) AS Point), CAST([] AS LineString), 1), 6);
SELECT dWithinSpheroid(CAST((nan, nan) AS Point), CAST((1, 1) AS Point), 1000000000), dWithinSpherical(CAST((1, 1) AS Point), CAST([] AS LineString), 1000000000), intersectsSpherical(CAST((nan, nan) AS Point), CAST((nan, nan) AS Point));
SELECT asText(closestPointSpheroid(CAST([] AS LineString), CAST((1, 1) AS Point)), 9), asText(closestPointSpherical(CAST((1, 1) AS Point), CAST((nan, nan) AS Point)), 9), asText(shortestLineSpheroid(CAST([] AS LineString), CAST((1, 1) AS Point)), 9), asText(shortestLineSpherical(CAST((1, 1) AS Point), CAST((nan, nan) AS Point)), 9);
SELECT round(areaSpheroid(CAST([] AS LineString)), 1), round(perimeterSpheroid(CAST((nan, nan) AS Point)), 6), round(azimuthSpheroid(CAST((1, 1) AS Point), CAST((1, 1) AS Point)), 9);
SELECT asText(projectSpheroid(CAST((1, 1) AS Point), CAST((1, 1) AS Point), 1000), 9), asText(projectSpheroid(CAST((1, 1) AS Point), CAST((nan, nan) AS Point), 0), 9);
SELECT asText(lineInterpolatePointSpheroid(CAST([] AS LineString), 0.5), 9), asText(lineInterpolatePointSpherical(CAST([] AS LineString), 0.5), 9), asText(lineInterpolatePointsSpheroid(CAST([] AS LineString), 0.5), 9), asText(lineInterpolatePointsSpherical(CAST([] AS LineString), 0.5, false), 9);
SELECT round(lineLocatePointSpheroid(CAST([] AS LineString), CAST((1, 1) AS Point)), 9), round(lineLocatePointSpherical(CAST([(0, 0), (1, 1)] AS LineString), CAST((nan, nan) AS Point)), 9), asText(lineSubstringSpheroid(CAST([] AS LineString), 0.1, 0.9), 9), asText(segmentizeSpherical(CAST([] AS LineString), 1), 9);

-- Where the functions differ from PostGIS.

-- `ST_DistanceSpheroid` of PostGIS returns -1 for an empty geometry, and so does its `ST_DistanceSphere` with a radius.
SELECT round(ST_DistanceSpheroid('POINT EMPTY', 'POINT(1 1)'), 6), round(ST_DistanceSphere('POINT(1 1)', 'POLYGON EMPTY', 1000), 6);

-- `ST_LineLocatePoint` of PostGIS returns 0 on the sphere.
SELECT round(lineLocatePointSpherical('LINESTRING(0 0,10 10)', 'POINT(5 0)'), 9), round(lineLocatePointSpherical('LINESTRING(0 0,10 10,20 5)', 'POINT(15 15)'), 9), round(lineLocatePointSpherical('LINESTRING(0 0,10 10,20 5)', 'POINT(-5 -5)'), 9), round(lineLocatePointSpherical('LINESTRING(0 0,10 10,20 5)', 'POINT(30 0)'), 9), round(lineLocatePointSpherical('LINESTRING EMPTY', 'POINT(2.3522 48.8566)'), 9);

-- No direction from a point to itself: PostGIS returns a point of NaN.
SELECT asText(projectSpheroid('POINT(1 1)', 'POINT(1 1)', 1000), 9), asText(projectSpheroid('POINT(1 1)', 'POINT(1 1)', 0), 9);

-- All longitudes are one point at a pole.
SELECT dWithinSpherical('POINT(0 90)', 'POINT(123 90)', 0), dWithinSpheroid('POINT(0 90)', 'POINT(123 90)', 0), intersectsSpherical('POINT(0 -90)', 'POINT(-77 -90)');

-- A line without length: its point is repeated.
SELECT asText(lineInterpolatePointsSpheroid('LINESTRING(3 4,3 4)', 0.4), 9), asText(lineInterpolatePointSpherical('LINESTRING(3 4,3 4)', 0.4), 9), round(lineLocatePointSpheroid('LINESTRING(3 4,3 4)', 'POINT(0 0)'), 9), asText(lineSubstringSpheroid('LINESTRING(3 4,3 4)', 0.2, 0.7), 9);

-- An edge over a pole.
SELECT asText(segmentizeSpherical('LINESTRING(0 80,180 80)', 1000000), 9), round(distanceSpherical('LINESTRING(0 80,180 80)', 'POINT(90 89)'), 6);

-- Arguments that are not constants: a constant geometry with a column, and two columns.
SELECT round(distanceSpheroid(g, 'POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))'), 6), round(distanceSpherical('LINESTRING(-10 40,5 45,20 50)', g), 6), round(distanceSpherical('LINESTRING(-10 40,5 45,20 50)', g, 1000), 5) FROM (SELECT arrayJoin(['POINT(2.35 48.86)', 'MULTIPOINT((10 10),(12 14),(-5 20))', 'LINESTRING(0 0,10 10,20 5)', 'MULTILINESTRING((0 30,10 35),(15 30,25 40))', 'POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 'POLYGON EMPTY']) AS g);
SELECT dWithinSpheroid(g, 'MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))', 2500000), dWithinSpherical('MULTIPOINT((27 27),(-20 5),(60 30))', g, 1500000), intersectsSpherical(g, 'LINESTRING(0 25,50 25)') FROM (SELECT arrayJoin(['POINT(2.35 48.86)', 'MULTIPOINT((10 10),(12 14),(-5 20))', 'LINESTRING(0 0,10 10,20 5)', 'MULTILINESTRING((0 30,10 35),(15 30,25 40))', 'POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 'POLYGON EMPTY']) AS g);
SELECT asText(closestPointSpheroid(g, 'POINT(-0.13 51.51)'), 9), asText(shortestLineSpherical('POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))', g), 9) FROM (SELECT arrayJoin(['POINT(2.35 48.86)', 'MULTIPOINT((10 10),(12 14),(-5 20))', 'LINESTRING(0 0,10 10,20 5)', 'MULTILINESTRING((0 30,10 35),(15 30,25 40))', 'POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 'POLYGON EMPTY']) AS g);
SELECT round(distanceSpheroid(g, h), 0), intersectsSpherical(h, g), asText(shortestLineSpheroid(h, g), 9) FROM (SELECT arrayJoin(['POINT(2.35 48.86)', 'MULTIPOINT((10 10),(12 14),(-5 20))', 'LINESTRING(0 0,10 10,20 5)', 'MULTILINESTRING((0 30,10 35),(15 30,25 40))', 'POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 'POLYGON EMPTY']) AS g, arrayJoin(['POINT(-0.13 51.51)', 'MULTILINESTRING((50 0,60 10),(55 -5,65 5,70 0))']) AS h);
SELECT round(areaSpheroid(g), 1), round(perimeterSpheroid(g), 6), asText(segmentizeSpherical(g, 3000000), 9) FROM (SELECT arrayJoin(['POINT(2.35 48.86)', 'MULTIPOINT((10 10),(12 14),(-5 20))', 'LINESTRING(0 0,10 10,20 5)', 'MULTILINESTRING((0 30,10 35),(15 30,25 40))', 'POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'MULTIPOLYGON(((40 40,20 45,45 30,40 40)),((20 35,10 30,10 10,30 5,45 20,20 35),(30 20,20 15,20 25,30 20)))', 'POLYGON EMPTY']) AS g);

-- A column of `Geometry` with a different type in each row and a NULL.
SELECT round(distanceSpheroid(g, CAST((-0.13, 51.51) AS Point)), 6), intersectsSpherical('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', g), round(areaSpheroid(g), 1), asText(closestPointSpherical(g, 'LINESTRING(-10 40,5 45,20 50)'), 9) FROM (SELECT arrayJoin([readWKT('POINT(2.35 48.86)'), readWKT('LINESTRING(0 0,10 10,20 5)'), readWKT('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), NULL]) AS g);

-- Numbers of a column.
SELECT dWithinSpheroid('POINT(2.3522 48.8566)', 'POINT(-0.1276 51.5072)', number * 100000), asText(lineInterpolatePointSpheroid('LINESTRING(0 0,10 10,20 5)', number / 4), 7), asText(lineInterpolatePointsSpherical('LINESTRING(0 0,10 10,20 5)', 0.3, number % 2 = 0), 9) FROM numbers(5) ORDER BY number;
SELECT asText(projectSpheroid('POINT(2.3522 48.8566)', 100000, number), 9), asText(projectSpheroid('POINT(2.3522 48.8566)', 'POINT(-0.1276 51.5072)', number * 1000), 9), asText(segmentizeSpherical('LINESTRING(0 0,0 10)', (number + 1) * 300000), 9), asText(lineSubstringSpheroid('LINESTRING(0 0,10 10,20 5)', number / 10, 0.5), 8) FROM numbers(3) ORDER BY number;

-- Rows with NULL.
SELECT round(distanceSpheroid(if(number = 1, NULL, 'POINT(2.3522 48.8566)'), 'POINT(-0.1276 51.5072)'), 6), intersectsSpherical('POINT(2.3522 48.8566)', if(number = 2, NULL, 'POINT(2.3522 48.8566)')), asText(closestPointSpheroid(if(number = 0, NULL, 'LINESTRING(0 0,10 10,20 5)'), 'POINT(2.3522 48.8566)'), 9) FROM numbers(3) ORDER BY number;

-- Two columns.
SELECT round(distanceSpheroid(materialize('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), materialize('POLYGON((-10 -10,0 -20,10 -10,0 -5,-10 -10))')), 6), dWithinSpherical(materialize('POINT(2.3522 48.8566)'), materialize('POINT(-0.1276 51.5072)'), materialize(350000)), asText(shortestLineSpherical(materialize('LINESTRING(0 0,10 10,20 5)'), materialize('MULTIPOLYGON(((50 50,60 50,60 60,50 60,50 50)),((-30 30,-20 30,-25 40,-30 30)))')), 9);

-- The number of points of a result.
SELECT nPoints(segmentizeSpherical('LINESTRING(0 0,90 0)', 1000)), nPoints(lineInterpolatePointsSpheroid('LINESTRING(0 0,90 0)', 0.001)), nPoints(lineInterpolatePointsSpherical('LINESTRING(0 0,90 0)', 0.001));

-- Exceptions of the functions.
SELECT distanceSpherical('POINT(2.3522 48.8566)', 'POINT(-0.1276 51.5072)', -1); -- { serverError BAD_ARGUMENTS }
SELECT distanceSpherical('POINT(2.3522 48.8566)', 'POINT(-0.1276 51.5072)', nan); -- { serverError BAD_ARGUMENTS }
SELECT distanceSpherical('POINT(2.3522 48.8566)', 'POINT(-0.1276 51.5072)', inf); -- { serverError BAD_ARGUMENTS }
SELECT azimuthSpheroid('LINESTRING(0 0,10 10,20 5)', 'POINT(2.3522 48.8566)'); -- { serverError BAD_ARGUMENTS }
SELECT azimuthSpheroid('POINT(2.3522 48.8566)', 'POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'); -- { serverError BAD_ARGUMENTS }
SELECT azimuthSpheroid('POINT EMPTY', 'POINT(2.3522 48.8566)'); -- { serverError BAD_ARGUMENTS }
SELECT azimuthSpheroid('POINT(2.3522 48.8566)', 'POINT EMPTY'); -- { serverError BAD_ARGUMENTS }
SELECT projectSpheroid('LINESTRING(0 0,10 10,20 5)', 1000, 1); -- { serverError BAD_ARGUMENTS }
SELECT projectSpheroid('POINT EMPTY', 1000, 1); -- { serverError BAD_ARGUMENTS }
SELECT projectSpheroid('POINT(2.3522 48.8566)', 20100000, 1); -- { serverError BAD_ARGUMENTS }
SELECT projectSpheroid('POINT(2.3522 48.8566)', inf, 1); -- { serverError BAD_ARGUMENTS }
SELECT projectSpheroid('POINT(2.3522 48.8566)', 1000, nan); -- { serverError BAD_ARGUMENTS }
SELECT projectSpheroid('LINESTRING(0 0,10 10,20 5)', 'POINT(2.3522 48.8566)', 1000); -- { serverError BAD_ARGUMENTS }
SELECT projectSpheroid('POINT(2.3522 48.8566)', 'MULTIPOINT((10 10),(12 14),(-5 20))', 1000); -- { serverError BAD_ARGUMENTS }
SELECT projectSpheroid('POINT(2.3522 48.8566)', 'POINT EMPTY', 1000); -- { serverError BAD_ARGUMENTS }
SELECT segmentizeSpherical('LINESTRING(0 0,10 10,20 5)', 0); -- { serverError BAD_ARGUMENTS }
SELECT segmentizeSpherical('LINESTRING(0 0,10 10,20 5)', -1); -- { serverError BAD_ARGUMENTS }
SELECT segmentizeSpherical('LINESTRING(0 0,180 0)', 1000000); -- { serverError BAD_ARGUMENTS }
SELECT areaSpheroid('POLYGON((0 0,1 0,1 1,0 1,0 0),(-10 -10,10 -10,10 10,-10 10,-10 -10))'); -- { serverError BAD_ARGUMENTS }
SELECT lineInterpolatePointSpheroid('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 0.5); -- { serverError BAD_ARGUMENTS }
SELECT lineInterpolatePointSpheroid('MULTILINESTRING((0 30,10 35),(15 30,25 40))', 0.5); -- { serverError BAD_ARGUMENTS }
SELECT lineInterpolatePointSpheroid('LINESTRING(0 0,10 10,20 5)', 1.5); -- { serverError BAD_ARGUMENTS }
SELECT lineInterpolatePointSpherical('LINESTRING(0 0,10 10,20 5)', -0.1); -- { serverError BAD_ARGUMENTS }
SELECT lineInterpolatePointSpherical('LINESTRING(0 0,10 10,20 5)', nan); -- { serverError BAD_ARGUMENTS }
SELECT lineInterpolatePointsSpheroid('POINT(2.3522 48.8566)', 0.5); -- { serverError BAD_ARGUMENTS }
SELECT lineInterpolatePointsSpheroid('LINESTRING(0 0,10 10,20 5)', 2); -- { serverError BAD_ARGUMENTS }
SELECT lineInterpolatePointsSpherical('LINESTRING(0 0,10 10,20 5)', -0.5, false); -- { serverError BAD_ARGUMENTS }
SELECT lineLocatePointSpheroid('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 'POINT(2.3522 48.8566)'); -- { serverError BAD_ARGUMENTS }
SELECT lineLocatePointSpheroid('LINESTRING(0 0,10 10,20 5)', 'LINESTRING(0 0,10 10,20 5)'); -- { serverError BAD_ARGUMENTS }
SELECT lineLocatePointSpherical('POINT(2.3522 48.8566)', 'POINT(2.3522 48.8566)'); -- { serverError BAD_ARGUMENTS }
SELECT lineSubstringSpheroid('POINT(2.3522 48.8566)', 0, 1); -- { serverError BAD_ARGUMENTS }
SELECT lineSubstringSpheroid('LINESTRING(0 0,10 10,20 5)', 0.7, 0.2); -- { serverError BAD_ARGUMENTS }
SELECT lineSubstringSpheroid('LINESTRING(0 0,10 10,20 5)', 0, 1.5); -- { serverError BAD_ARGUMENTS }
SELECT lineSubstringSpheroid('LINESTRING(0 0,10 10,20 5)', -0.5, 1); -- { serverError BAD_ARGUMENTS }

-- A result of more than 10,000,000 points.
SELECT segmentizeSpherical('LINESTRING(0 0,90 0)', 0.5); -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT segmentizeSpherical('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))', 1); -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT lineInterpolatePointsSpheroid('LINESTRING(0 0,10 10,20 5)', 9e-08); -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT lineInterpolatePointsSpherical('LINESTRING(0 0,10 10,20 5)', 1e-300, true); -- { serverError TOO_LARGE_ARRAY_SIZE }

-- Exceptions for the arguments.
SELECT distanceSpheroid(CAST((inf, 0) AS Point), CAST((0, 0) AS Point)); -- { serverError BAD_ARGUMENTS }
SELECT areaSpheroid(CAST([[(0, 0), (nan, 0), (1, 1)]] AS Polygon)); -- { serverError BAD_ARGUMENTS }
SELECT distanceSpheroid('POINT(0 0)', 'not a geometry'); -- { serverError CANNOT_PARSE_TEXT }
SELECT intersectsSpherical('POINT(0 0)', unhex('0102')); -- { serverError INCORRECT_DATA }
SELECT distanceSpherical('GEOMETRYCOLLECTION(POINT(0 0))', 'POINT(0 0)'); -- { serverError BAD_ARGUMENTS }
SELECT distanceSpheroid('POINT(0 0)'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_DistanceSpheroid('POINT(0 0)', 'POINT(1 1)', 'SPHEROID["WGS 84",6378137,298.257223563]'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT distanceSpherical('POINT(0 0)', 'POINT(1 1)', 1, 2); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT areaSpheroid(); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT lineInterpolatePointsSpheroid('LINESTRING(0 0,1 1)'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT projectSpheroid('POINT(0 0)', 1000); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT distanceSpheroid('POINT(0 0)', 1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT distanceSpherical('POINT(0 0)', 'POINT(1 1)', 'a radius'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT dWithinSpheroid('POINT(0 0)', 'POINT(1 1)', 'POINT(2 2)'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT projectSpheroid(1, 2, 3); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT segmentizeSpherical(1000, 'LINESTRING(0 0,1 1)'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
