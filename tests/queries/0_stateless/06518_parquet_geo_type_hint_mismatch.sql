-- Tags: no-fasttest
-- Tag no-fasttest: the fasttest build has no Parquet support

-- A geo type hint in the read structure of a Parquet column that carries the `GEOMETRY` logical
-- type selects the geometry type to decode the WKB into directly, and a value of another type is
-- an error (`output_format_parquet_geometry_logical_type` in src/Core/FormatFactorySettings.h;
-- the hint is applied in src/Processors/Formats/Impl/Parquet/SchemaConverter.cpp).
-- The file below holds one WKB Point, so only the `Point` hint and the `Geometry` hint (which
-- accepts any geometry) decode it; every other geo type hint must be rejected.

INSERT INTO FUNCTION file(concat(currentDatabase(), '/06518_geo_hint.parquet'), Parquet, 'g Point')
SELECT (1.0, 2.0)
SETTINGS engine_file_truncate_on_insert = 1,
         output_format_parquet_geometadata = 1,
         output_format_parquet_geometry_logical_type = 1;

-- The matching hint decodes the point, and so does the `Geometry` hint, which holds any geometry.
SELECT * FROM file(concat(currentDatabase(), '/06518_geo_hint.parquet'), Parquet, 'g Point');
SELECT * FROM file(concat(currentDatabase(), '/06518_geo_hint.parquet'), Parquet, 'g Geometry');

-- A hint of any other geo type rejects the Point value.
SELECT * FROM file(concat(currentDatabase(), '/06518_geo_hint.parquet'), Parquet, 'g MultiPoint'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM file(concat(currentDatabase(), '/06518_geo_hint.parquet'), Parquet, 'g LineString'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM file(concat(currentDatabase(), '/06518_geo_hint.parquet'), Parquet, 'g Polygon'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM file(concat(currentDatabase(), '/06518_geo_hint.parquet'), Parquet, 'g MultiLineString'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM file(concat(currentDatabase(), '/06518_geo_hint.parquet'), Parquet, 'g MultiPolygon'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM file(concat(currentDatabase(), '/06518_geo_hint.parquet'), Parquet, 'g GeometryCollection'); -- { serverError BAD_ARGUMENTS }

-- `Ring` has the same structure as a line string and is decoded as one, so it is rejected too.
SELECT * FROM file(concat(currentDatabase(), '/06518_geo_hint.parquet'), Parquet, 'g Ring'); -- { serverError BAD_ARGUMENTS }
