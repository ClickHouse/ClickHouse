-- `GeometryCollection` columns, and `Geometry` columns with collections, in tables:
-- wide and compact parts of `MergeTree` (with and without marks of substreams), merges, mutations, subcolumns, and the engines `Memory` and `StripeLog`.
-- The table with wide parts has only the two columns: every `Geometry` column is 48 files with data, and with more columns the test is slow on object storage.

DROP TABLE IF EXISTS geo_collection_source;
DROP TABLE IF EXISTS geo_collection_wide;
DROP TABLE IF EXISTS geo_collection_compact;
DROP TABLE IF EXISTS geo_collection_compact_no_substream_marks;
DROP TABLE IF EXISTS geo_collection_memory;
DROP TABLE IF EXISTS geo_collection_stripe_log;

CREATE TABLE geo_collection_source (id UInt32, g Geometry, c_wkt String) ENGINE = Memory;
INSERT INTO geo_collection_source VALUES
    (1, readWKT('POINT(1 2)'), 'GEOMETRYCOLLECTION EMPTY'),
    (2, readWKT('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))'), 'GEOMETRYCOLLECTION(POINT(3 4))'),
    (3, readWKT('GEOMETRYCOLLECTION EMPTY'), 'GEOMETRYCOLLECTION(MULTIPOINT(1 1,2 2),POLYGON((0 0,10 0,10 10,0 10,0 0)),POINT(5 6))'),
    (4, NULL, 'GEOMETRYCOLLECTION(LINESTRING(0 0,1 1),LINESTRING(2 2,3 3))'),
    (5, readWKT('MULTIPOINT((1 1),(2 2))'), 'GEOMETRYCOLLECTION EMPTY'),
    (6, readWKT('GEOMETRYCOLLECTION(MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((20 20,30 20,30 30,20 20))),MULTILINESTRING((0 0,1 1),(2 2,3 3)),POINT(7 8))'), 'GEOMETRYCOLLECTION(POINT(9 10),POINT(11 12))'),
    (7, readWKT('POLYGON((0 0,10 0,10 10,0 10,0 0))'), 'GEOMETRYCOLLECTION(MULTILINESTRING((0 0,1 1)))');

CREATE TABLE geo_collection_wide (id UInt32, g Geometry, c GeometryCollection)
    ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
CREATE TABLE geo_collection_compact (id UInt32, g Geometry, c GeometryCollection, a Array(Geometry), t Tuple(g Geometry, c GeometryCollection))
    ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = '100G', min_rows_for_wide_part = 1000000000, write_marks_for_substreams_in_compact_parts = 1;
CREATE TABLE geo_collection_compact_no_substream_marks (id UInt32, g Geometry, c GeometryCollection, a Array(Geometry), t Tuple(g Geometry, c GeometryCollection))
    ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = '100G', min_rows_for_wide_part = 1000000000, write_marks_for_substreams_in_compact_parts = 0;
CREATE TABLE geo_collection_memory (id UInt32, g Geometry, c GeometryCollection, a Array(Geometry), t Tuple(g Geometry, c GeometryCollection)) ENGINE = Memory;
CREATE TABLE geo_collection_stripe_log (id UInt32, g Geometry, c GeometryCollection, a Array(Geometry), t Tuple(g Geometry, c GeometryCollection)) ENGINE = StripeLog;

-- The parts are kept apart until the merges below.
SYSTEM STOP MERGES geo_collection_wide;
SYSTEM STOP MERGES geo_collection_compact;
SYSTEM STOP MERGES geo_collection_compact_no_substream_marks;

-- The first part has no collection in the `Geometry` column, the second part has collections and a `NULL`, the third one has only collections.
INSERT INTO geo_collection_wide SELECT id, g, readWKTGeometryCollection(c_wkt) FROM geo_collection_source WHERE id IN (1, 5, 7);
INSERT INTO geo_collection_wide SELECT id, g, readWKTGeometryCollection(c_wkt) FROM geo_collection_source WHERE id IN (2, 4);
INSERT INTO geo_collection_wide SELECT id, g, readWKTGeometryCollection(c_wkt) FROM geo_collection_source WHERE id IN (3, 6);

INSERT INTO geo_collection_compact SELECT id, g, readWKTGeometryCollection(c_wkt), [g, readWKT(c_wkt)], (g, readWKTGeometryCollection(c_wkt)) FROM geo_collection_source WHERE id IN (1, 5, 7);
INSERT INTO geo_collection_compact SELECT id, g, readWKTGeometryCollection(c_wkt), [g, readWKT(c_wkt)], (g, readWKTGeometryCollection(c_wkt)) FROM geo_collection_source WHERE id IN (2, 4);
INSERT INTO geo_collection_compact SELECT id, g, readWKTGeometryCollection(c_wkt), [g, readWKT(c_wkt)], (g, readWKTGeometryCollection(c_wkt)) FROM geo_collection_source WHERE id IN (3, 6);

INSERT INTO geo_collection_compact_no_substream_marks SELECT id, g, readWKTGeometryCollection(c_wkt), [g, readWKT(c_wkt)], (g, readWKTGeometryCollection(c_wkt)) FROM geo_collection_source WHERE id IN (1, 5, 7);
INSERT INTO geo_collection_compact_no_substream_marks SELECT id, g, readWKTGeometryCollection(c_wkt), [g, readWKT(c_wkt)], (g, readWKTGeometryCollection(c_wkt)) FROM geo_collection_source WHERE id IN (2, 4);
INSERT INTO geo_collection_compact_no_substream_marks SELECT id, g, readWKTGeometryCollection(c_wkt), [g, readWKT(c_wkt)], (g, readWKTGeometryCollection(c_wkt)) FROM geo_collection_source WHERE id IN (3, 6);

INSERT INTO geo_collection_memory SELECT id, g, readWKTGeometryCollection(c_wkt), [g, readWKT(c_wkt)], (g, readWKTGeometryCollection(c_wkt)) FROM geo_collection_source;
INSERT INTO geo_collection_stripe_log SELECT id, g, readWKTGeometryCollection(c_wkt), [g, readWKT(c_wkt)], (g, readWKTGeometryCollection(c_wkt)) FROM geo_collection_source WHERE id < 4;
INSERT INTO geo_collection_stripe_log SELECT id, g, readWKTGeometryCollection(c_wkt), [g, readWKT(c_wkt)], (g, readWKTGeometryCollection(c_wkt)) FROM geo_collection_source WHERE id >= 4;

SELECT 'Types';
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 'geo_collection_compact' ORDER BY position;
SELECT table, part_type, count() FROM system.parts WHERE database = currentDatabase() AND table LIKE 'geo\_collection\_%' AND active GROUP BY ALL ORDER BY ALL;

SELECT 'Wide parts';
SELECT id, variantType(g), wkt(g), wkt(c) FROM geo_collection_wide ORDER BY id;

SELECT 'Compact parts';
SELECT id, variantType(g), wkt(g), wkt(c), arrayMap(x -> wkt(x), a), wkt(t.g), wkt(t.c) FROM geo_collection_compact ORDER BY id;

SELECT 'All the tables have the same content';
SELECT count(), sum(cityHash64(id, wkt(g), wkt(c))) FROM geo_collection_wide;
SELECT count(), sum(cityHash64(id, wkt(g), wkt(c))) FROM geo_collection_compact;
SELECT count(), sum(cityHash64(id, wkt(g), wkt(c))) FROM geo_collection_compact_no_substream_marks;
SELECT count(), sum(cityHash64(id, wkt(g), wkt(c))) FROM geo_collection_memory;
SELECT count(), sum(cityHash64(id, wkt(g), wkt(c))) FROM geo_collection_stripe_log;
SELECT count(), sum(cityHash64(id, wkt(g), wkt(c), arrayMap(x -> wkt(x), a), wkt(t.g), wkt(t.c))) FROM geo_collection_compact;
SELECT count(), sum(cityHash64(id, wkt(g), wkt(c), arrayMap(x -> wkt(x), a), wkt(t.g), wkt(t.c))) FROM geo_collection_compact_no_substream_marks;
SELECT count(), sum(cityHash64(id, wkt(g), wkt(c), arrayMap(x -> wkt(x), a), wkt(t.g), wkt(t.c))) FROM geo_collection_memory;
SELECT count(), sum(cityHash64(id, wkt(g), wkt(c), arrayMap(x -> wkt(x), a), wkt(t.g), wkt(t.c))) FROM geo_collection_stripe_log;

SELECT 'Subcolumns';
SELECT id, g.GeometryCollection, g.Point, g.MultiPoint, length(g.GeometryCollection), c.size0 FROM geo_collection_wide ORDER BY id;
SELECT id, g.GeometryCollection, g.Point, g.MultiPoint, length(g.GeometryCollection), c.size0 FROM geo_collection_compact ORDER BY id;
SELECT id, g.GeometryCollection, g.Point, g.MultiPoint, length(g.GeometryCollection), c.size0 FROM geo_collection_compact_no_substream_marks ORDER BY id;
SELECT id, g.GeometryCollection, g.Point, g.MultiPoint, length(g.GeometryCollection), c.size0 FROM geo_collection_memory ORDER BY id;
SELECT id, g.GeometryCollection, g.Point, g.MultiPoint, length(g.GeometryCollection), c.size0 FROM geo_collection_stripe_log ORDER BY id;

SELECT 'Only one alternative is read';
SELECT id, g.GeometryCollection FROM geo_collection_wide WHERE variantType(g) = 'GeometryCollection' ORDER BY id;
SELECT id, g.GeometryCollection FROM geo_collection_compact WHERE variantType(g) = 'GeometryCollection' ORDER BY id;
SELECT id, g.GeometryCollection FROM geo_collection_compact_no_substream_marks WHERE variantType(g) = 'GeometryCollection' ORDER BY id;
SELECT id, g.Polygon FROM geo_collection_wide WHERE id >= 6 ORDER BY id;
SELECT id, g.Polygon FROM geo_collection_compact WHERE id >= 6 ORDER BY id;
SELECT id, g.Polygon FROM geo_collection_compact_no_substream_marks WHERE id >= 6 ORDER BY id;

SELECT 'Members';
SELECT id, arrayMap(member -> variantType(member), c), variantElement(c[1], 'Point'), arrayMap(member -> variantElement(member, 'LineString'), c) FROM geo_collection_wide ORDER BY id;

SELECT 'Subcolumns of the members';
SELECT id, c.Point, c.LineString, c.Point.null, g.GeometryCollection.Point, g.GeometryCollection.size0 FROM geo_collection_wide ORDER BY id;
SELECT id, c.Point, c.LineString, c.Point.null, g.GeometryCollection.Point, g.GeometryCollection.size0 FROM geo_collection_compact ORDER BY id;
SELECT id, c.Point, c.LineString, c.Point.null, g.GeometryCollection.Point, g.GeometryCollection.size0 FROM geo_collection_compact_no_substream_marks ORDER BY id;
SELECT sum(length(c.Point)), sum(arrayCount(x -> x IS NOT NULL, c.Point)), sum(arrayCount(x -> x IS NOT NULL, g.GeometryCollection.Point)) FROM geo_collection_wide;
SELECT sum(length(c.Point)), sum(arrayCount(x -> x IS NOT NULL, c.Point)), sum(arrayCount(x -> x IS NOT NULL, g.GeometryCollection.Point)) FROM geo_collection_compact;
SELECT sum(length(c.Point)), sum(arrayCount(x -> x IS NOT NULL, c.Point)), sum(arrayCount(x -> x IS NOT NULL, g.GeometryCollection.Point)) FROM geo_collection_compact_no_substream_marks;

SELECT 'After merges';
SYSTEM START MERGES geo_collection_wide;
SYSTEM START MERGES geo_collection_compact;
SYSTEM START MERGES geo_collection_compact_no_substream_marks;
OPTIMIZE TABLE geo_collection_wide FINAL;
OPTIMIZE TABLE geo_collection_compact FINAL;
OPTIMIZE TABLE geo_collection_compact_no_substream_marks FINAL;
SELECT table, part_type, count() FROM system.parts WHERE database = currentDatabase() AND table LIKE 'geo\_collection\_%' AND active GROUP BY ALL ORDER BY ALL;
SELECT count(), sum(cityHash64(id, wkt(g), wkt(c))) FROM geo_collection_wide;
SELECT count(), sum(cityHash64(id, wkt(g), wkt(c), arrayMap(x -> wkt(x), a), wkt(t.g), wkt(t.c))) FROM geo_collection_compact;
SELECT count(), sum(cityHash64(id, wkt(g), wkt(c), arrayMap(x -> wkt(x), a), wkt(t.g), wkt(t.c))) FROM geo_collection_compact_no_substream_marks;
SELECT id, g.GeometryCollection, g.Point, g.MultiPoint, length(g.GeometryCollection), c.size0 FROM geo_collection_wide ORDER BY id;
SELECT id, g.GeometryCollection, g.Point, g.MultiPoint, length(g.GeometryCollection), c.size0 FROM geo_collection_compact ORDER BY id;
SELECT id, g.GeometryCollection, g.Point, g.MultiPoint, length(g.GeometryCollection), c.size0 FROM geo_collection_compact_no_substream_marks ORDER BY id;
SELECT sum(length(c.Point)), sum(arrayCount(x -> x IS NOT NULL, c.Point)), sum(arrayCount(x -> x IS NOT NULL, g.GeometryCollection.Point)) FROM geo_collection_wide;
SELECT sum(length(c.Point)), sum(arrayCount(x -> x IS NOT NULL, c.Point)), sum(arrayCount(x -> x IS NOT NULL, g.GeometryCollection.Point)) FROM geo_collection_compact;
SELECT sum(length(c.Point)), sum(arrayCount(x -> x IS NOT NULL, c.Point)), sum(arrayCount(x -> x IS NOT NULL, g.GeometryCollection.Point)) FROM geo_collection_compact_no_substream_marks;

SELECT 'A mutation';
ALTER TABLE geo_collection_wide UPDATE g = readWKT('GEOMETRYCOLLECTION(POINT(100 200))') WHERE id = 1 SETTINGS mutations_sync = 2;
ALTER TABLE geo_collection_compact UPDATE g = readWKT('GEOMETRYCOLLECTION(POINT(100 200))') WHERE id = 1 SETTINGS mutations_sync = 2;
SELECT id, variantType(g), wkt(g) FROM geo_collection_wide WHERE id <= 2 ORDER BY id;
SELECT id, variantType(g), wkt(g) FROM geo_collection_compact WHERE id <= 2 ORDER BY id;

DROP TABLE geo_collection_source;
DROP TABLE geo_collection_wide;
DROP TABLE geo_collection_compact;
DROP TABLE geo_collection_compact_no_substream_marks;
DROP TABLE geo_collection_memory;
DROP TABLE geo_collection_stripe_log;
