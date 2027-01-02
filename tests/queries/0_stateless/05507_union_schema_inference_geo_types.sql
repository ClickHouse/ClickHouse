-- Tags: no-fasttest
-- Tag no-fasttest: depends on Parquet support

SELECT toTypeName([readWkt('POINT(1 2)'), readWkt('POLYGON((0 0, 1 0, 1 1, 0 0))')]);
SELECT toTypeName(if(1, readWkt('POINT(1 2)'), readWkt('POLYGON((0 0, 1 0, 1 1, 0 0))')));
SELECT toTypeName(multiIf(0, readWkt('POINT(1 2)'), 1, readWkt('LINESTRING(0 0, 1 1)'), readWkt('POLYGON((0 0, 1 0, 1 1, 0 0))')));
SELECT toTypeName(coalesce(readWkt('POINT(1 2)'), readWkt('POLYGON((0 0, 1 0, 1 1, 0 0))')));

SELECT toTypeName([(1., 2.)::Point, [(0., 0.), (1., 1.)]::Ring]);
SELECT toTypeName([[[(0., 0.)]]::Polygon, [[[(1., 1.)]]]::MultiPolygon]);
-- A Geo type together with a non-Geo type is resolved by the generic rules.
SELECT toTypeName([(1., 2.)::Point, (3., 4.)]);
-- Distinct Geo types are not suspicious variants, even though their common supertype is `Geometry`.
SELECT [[(0., 0.)]]::Polygon::Variant(Polygon, MultiPolygon) AS v, toTypeName(v);

INSERT INTO FUNCTION file(currentDatabase() || '_05507_p1.parquet', 'Parquet', 'id UInt32, g Point') SELECT 1, (1., 2.) SETTINGS engine_file_truncate_on_insert = 1;
INSERT INTO FUNCTION file(currentDatabase() || '_05507_p2.parquet', 'Parquet', 'id UInt32, g Polygon') SELECT 2, [[(0., 0.), (1., 0.), (1., 1.), (0., 0.)]] SETTINGS engine_file_truncate_on_insert = 1;

DESC file(currentDatabase() || '_05507_p{1,2}.parquet') SETTINGS schema_inference_mode = 'union', schema_inference_make_columns_nullable = 0;
SELECT id, toTypeName(g), g FROM file(currentDatabase() || '_05507_p{1,2}.parquet') ORDER BY id SETTINGS schema_inference_mode = 'union', schema_inference_make_columns_nullable = 0;

-- Distinct Geo types with the same storage layout in different files.
INSERT INTO FUNCTION file(currentDatabase() || '_05507_ls.parquet', 'Parquet', 'id UInt32, g LineString') SELECT 1, [(0., 0.), (1., 1.)] SETTINGS engine_file_truncate_on_insert = 1;
INSERT INTO FUNCTION file(currentDatabase() || '_05507_mp.parquet', 'Parquet', 'id UInt32, g MultiPoint') SELECT 2, [(0., 0.), (1., 0.)] SETTINGS engine_file_truncate_on_insert = 1;
SELECT id, toTypeName(g), wkt(g) FROM file(currentDatabase() || '_05507_{ls,mp}.parquet') ORDER BY id SETTINGS schema_inference_mode = 'union', schema_inference_make_columns_nullable = 0;
