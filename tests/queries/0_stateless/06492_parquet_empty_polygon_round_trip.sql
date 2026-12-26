SET engine_file_truncate_on_insert = 1;

DROP TABLE IF EXISTS geo_empty;
CREATE TABLE geo_empty (id UInt32, p Polygon, m MultiPolygon, g Geometry) ENGINE = Memory;
INSERT INTO geo_empty
SELECT 1, '[]'::Polygon, '[[],[[(0,0),(1,0),(1,1)]]]'::MultiPolygon, '[]'::Polygon::Geometry
UNION ALL
SELECT 2, '[[(0,0),(1,0),(1,1)]]'::Polygon, '[]'::MultiPolygon, '[[(0,0),(1,0),(1,1)]]'::Polygon::Geometry
UNION ALL
SELECT 3, '[[],[(0,0),(1,0),(1,1)]]'::Polygon, '[[]]'::MultiPolygon, '[[],[[(0,0),(1,0),(1,1)]]]'::MultiPolygon::Geometry;

INSERT INTO FUNCTION file(currentDatabase() || '_empty_polygon.parquet', Parquet)
SELECT * FROM geo_empty ORDER BY id SETTINGS output_format_parquet_geometry_logical_type = 1;

SELECT id, p, m, variantType(g), g FROM file(currentDatabase() || '_empty_polygon.parquet', Parquet) ORDER BY id;

SELECT id, p, m, variantType(g), g
FROM file(currentDatabase() || '_empty_polygon.parquet', Parquet, 'id UInt32, p Polygon, m MultiPolygon, g Geometry') ORDER BY id;

-- A polygon with one empty ring has the same WKB as a polygon without rings.
INSERT INTO FUNCTION file(currentDatabase() || '_one_empty_ring.parquet', Parquet, 'p Polygon') SELECT '[[]]'::Polygon;
SELECT p FROM file(currentDatabase() || '_one_empty_ring.parquet', Parquet, 'p Polygon');

DROP TABLE geo_empty;
