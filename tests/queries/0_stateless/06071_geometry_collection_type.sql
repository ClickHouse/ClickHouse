-- The `GeometryCollection` data type: an array of geometries of different types, and an alternative of `Geometry`.

-- { echoOn }

SELECT readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))') AS c, toTypeName(c), length(c);
SELECT CAST([], 'GeometryCollection') AS c, toTypeName(c), length(c);
SELECT name FROM system.data_type_families WHERE name = 'GeometryCollection';

-- The members are a `Variant` of the other geo types but `Ring`, with the discriminators in the order of the names.
SELECT toTypeName(c[1]), arrayMap(member -> variantType(member), c)
FROM (SELECT readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1),POLYGON((0 0,1 0,1 1,0 0)),MULTIPOINT(1 1),MULTILINESTRING((0 0,1 1)),MULTIPOLYGON(((0 0,1 0,1 1,0 0))))') AS c);
SELECT variantElement(c[1], 'Point'), variantElement(c[2], 'LineString'), variantElement(c[2], 'Point'), arrayMap(member -> variantElement(member, 'Point'), c)
FROM (SELECT readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))') AS c);

-- A value of the type is an array of the geo types, so it can be built by a cast.
-- The common type of distinct geo types is `Geometry`, which has more alternatives than the members, so the members are cast first.
SELECT CAST([CAST((1, 2)::Point, 'Variant(LineString, Point)'), CAST([(0, 0), (1, 1)]::LineString, 'Variant(LineString, Point)')], 'GeometryCollection') AS c, toTypeName(c), wkt(c) SETTINGS allow_suspicious_variant_types = 1;
SELECT CAST(c, 'Array(Variant(LineString, MultiLineString, MultiPoint, MultiPolygon, Point, Polygon))') AS a, toTypeName(a), CAST(a, 'GeometryCollection') AS c2, toTypeName(c2), wkt(c2)
FROM (SELECT readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))') AS c);

-- `GeometryCollection` is an alternative of `Geometry`.
SELECT readWKT('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))') AS g, toTypeName(g), variantType(g);
SELECT c::Geometry AS g, toTypeName(g), variantType(g), g.GeometryCollection AS c2, toTypeName(c2), variantElement(g, 'GeometryCollection') AS c3, toTypeName(c3)
FROM (SELECT readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))') AS c);
SELECT g, variantType(g), g.GeometryCollection, g.Point, length(g.GeometryCollection)
FROM (SELECT readWKT(arrayJoin(['POINT(1 2)', 'GEOMETRYCOLLECTION(POINT(3 4))', 'GEOMETRYCOLLECTION EMPTY', 'MULTIPOINT(5 6)'])) AS g);

-- The type in table definitions: the similar alternatives are allowed, as in `Geometry`.
DROP TABLE IF EXISTS geo_collection_type;
CREATE TABLE geo_collection_type (id UInt32, c GeometryCollection, g Geometry, n Nested(c GeometryCollection), m Map(String, GeometryCollection), d GeometryCollection DEFAULT readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(0 0))')) ENGINE = Memory;
INSERT INTO geo_collection_type (id, c, g, n.c, m) SELECT 1, readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(1 2))'), readWKT('GEOMETRYCOLLECTION(LINESTRING(0 0,1 1))'), [readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(3 4))')], map('k', readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(5 6))'));
INSERT INTO geo_collection_type (id) VALUES (2);
SELECT id, c, g, n.c, m, d, wkt(c), wkt(g), wkt(m['k']), wkt(d) FROM geo_collection_type ORDER BY id;
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 'geo_collection_type' ORDER BY position;
DROP TABLE geo_collection_type;

-- A `Variant` of similar types that is not the one of the members is still suspicious.
CREATE TABLE geo_collection_type (v Variant(LineString, MultiPoint)) ENGINE = Memory; -- { serverError ILLEGAL_COLUMN }
CREATE TABLE geo_collection_type (v Array(Variant(LineString, MultiLineString, MultiPoint, MultiPolygon, Point, Polygon, Ring))) ENGINE = Memory; -- { serverError ILLEGAL_COLUMN }

-- Values in text formats. The text of a value does not tell the types of the members, so a member is read as the first type that fits:
-- an array of points is a `LineString` rather than a `MultiPoint`, and an array of arrays of points is a `MultiLineString` rather than a `Polygon`.
SELECT readWKT('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))') AS g, readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(1 2),MULTIPOLYGON(((0 0,1 0,1 1,0 0))))') AS c FORMAT JSONEachRow;
SELECT c, wkt(c) FROM format(JSONEachRow, 'c GeometryCollection', '{"c":[[1,2],[[0,0],[1,1]],[[[0,0],[1,0],[1,1],[0,0]]],[[[[0,0],[1,0],[1,1],[0,0]]]]]}');
SELECT c, wkt(c) FROM format(TSV, 'c GeometryCollection', '[(1,2),[(0,0),(1,1)]]');
SELECT c, wkt(c) FROM format(Values, 'c GeometryCollection', '([(1,2),[(0,0),(1,1)]]), ([])');

-- Comparison, sorting and grouping. The members are a `Variant`, so the settings for the suspicious types are needed, as for `Geometry`.
SELECT wkt(c) FROM (SELECT readWKTGeometryCollection(arrayJoin(['GEOMETRYCOLLECTION(POINT(3 4))', 'GEOMETRYCOLLECTION EMPTY', 'GEOMETRYCOLLECTION(POINT(1 2),POINT(0 0))', 'GEOMETRYCOLLECTION(POINT(1 2))'])) AS c) ORDER BY c SETTINGS allow_suspicious_types_in_order_by = 0; -- { serverError ILLEGAL_COLUMN }
SELECT wkt(c) FROM (SELECT readWKTGeometryCollection(arrayJoin(['GEOMETRYCOLLECTION(POINT(3 4))', 'GEOMETRYCOLLECTION EMPTY', 'GEOMETRYCOLLECTION(POINT(1 2),POINT(0 0))', 'GEOMETRYCOLLECTION(POINT(1 2))'])) AS c) ORDER BY c SETTINGS allow_suspicious_types_in_order_by = 1;
SELECT wkt(c), count() FROM (SELECT readWKTGeometryCollection(arrayJoin(['GEOMETRYCOLLECTION(POINT(3 4))', 'GEOMETRYCOLLECTION EMPTY', 'GEOMETRYCOLLECTION(POINT(3 4))'])) AS c) GROUP BY c ORDER BY c SETTINGS allow_suspicious_types_in_group_by = 1, allow_suspicious_types_in_order_by = 1;
SELECT readWKT('GEOMETRYCOLLECTION(POINT(1 2))') = readWKT('GEOMETRYCOLLECTION(POINT(1 2))'), readWKT('GEOMETRYCOLLECTION(POINT(1 2))') = readWKT('GEOMETRYCOLLECTION(POINT(1 3))');
SELECT readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(1 2))') = readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(1 2))'), readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(1 2))') = readWKTGeometryCollection('GEOMETRYCOLLECTION(LINESTRING(1 2,3 4))');

-- The binary encoding of the type keeps the name.
SELECT toTypeName(d), dynamicType(d), d FROM (SELECT readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(1 2))')::Dynamic AS d);
