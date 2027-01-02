-- The functions with the names of PostGIS over columns with collections of geometries of different types:
-- the `GeometryCollection` data type, `Geometry` with rows of different types, strings, constants, and NULL.

DROP TABLE IF EXISTS geometry_collections;
CREATE TABLE geometry_collections (id UInt32, g Geometry, c GeometryCollection, s String, n Nullable(String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO geometry_collections SELECT
    number,
    readWKT(wkt),
    readWKTGeometryCollection(if(startsWith(wkt, 'GEOMETRYCOLLECTION'), wkt, concat('GEOMETRYCOLLECTION(', wkt, ')'))),
    wkt,
    if(number % 3 = 2, NULL, wkt)
FROM (SELECT number, ['POINT(1 2)', 'GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,3 4),POLYGON((0 0,4 0,4 4,0 4,0 0)))', 'LINESTRING(0 0,3 4)', 'GEOMETRYCOLLECTION EMPTY', 'POLYGON((0 0,4 0,4 4,0 4,0 0))', 'GEOMETRYCOLLECTION(MULTIPOINT((1 1),(2 2)),POINT(3 3))'][number + 1] AS wkt FROM numbers(6));

SELECT '-- A column of Geometry: every row has its type';
SELECT id, ST_GeometryType(g), ST_NumGeometries(g), ST_NPoints(g), ST_Area(g), ST_Length(g), ST_AsText(ST_Envelope(g)), ST_AsText(ST_Translate(g, 1, 1)) FROM geometry_collections ORDER BY id;
SELECT '-- A column of GeometryCollection';
SELECT id, ST_GeometryType(c), ST_NumGeometries(c), ST_NPoints(c), ST_Area(c), ST_Length(c), ST_AsText(ST_Centroid(c)), ST_AsText(ST_Reverse(c)) FROM geometry_collections ORDER BY id;
SELECT '-- Strings, and strings with NULL';
SELECT id, ST_GeometryType(s), ST_Dimension(s), ST_IsEmpty(s), ST_AsText(ST_CollectionExtract(s, 1)), ST_NumGeometries(n), ST_AsText(ST_ConvexHull(n)) FROM geometry_collections ORDER BY id;
SELECT '-- Two columns, and a column with a constant';
SELECT id, ST_Intersects(g, c), ST_Distance(g, 'POINT(10 10)'), ST_AsText(ST_Intersection(c, 'POLYGON((1 1,20 1,20 3,1 3,1 1))')), ST_AsText(ST_ClosestPoint('GEOMETRYCOLLECTION(POINT(10 10),LINESTRING(-5 -5,-5 5))', g)) FROM geometry_collections ORDER BY id;
SELECT '-- The types of the results';
SELECT toTypeName(ST_NumGeometries(c)), toTypeName(ST_Area(c)), toTypeName(ST_AsText(c)), toTypeName(ST_Centroid(c)), toTypeName(ST_Reverse(c)), toTypeName(ST_Intersection(c, g)), toTypeName(ST_NumGeometries(n)), toTypeName(ST_Reverse(g)) FROM geometry_collections LIMIT 1;
SELECT '-- Aggregates and arrays';
SELECT ST_AsText(ST_Collect(groupArray(s))), ST_AsText(ST_Union(groupArray(s))) FROM (SELECT s FROM geometry_collections WHERE id IN (0, 2, 4) ORDER BY id);
SELECT ST_AsText(ST_Collect(groupArray(g))), ST_AsText(ST_Union(groupArray(g))) FROM (SELECT g FROM geometry_collections WHERE id IN (0, 1, 5) ORDER BY id);
SELECT '-- Many rows';
SELECT count(), sum(ST_NumGeometries(x)), sum(ST_NPoints(x)), sum(ST_Area(x)), countIf(ST_Intersects(x, 'POINT(1 1)'))
FROM (SELECT ST_Translate(arrayJoin(['GEOMETRYCOLLECTION(POINT(1 1),POLYGON((0 0,4 0,4 4,0 4,0 0)))', 'POINT(1 1)', 'GEOMETRYCOLLECTION EMPTY']), number % 5, 0) AS x FROM numbers(3000));

DROP TABLE geometry_collections;
