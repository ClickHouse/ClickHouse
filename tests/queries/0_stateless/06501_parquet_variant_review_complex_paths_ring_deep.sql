-- Tags: no-fasttest
-- no-fasttest: `Parquet` format is not supported in fasttest.

-- A custom-named container (`Ring`) is a separate logical type of a `Dynamic` value: it is not read as a plain array.
WITH CAST([(1., 2.)] AS Ring)::Dynamic AS d SELECT dynamicType(d), dynamicElement(d, 'Array(Tuple(Float64, Float64))'), dynamicElement(d, 'Ring');
SELECT arrayMap(d -> dynamicElement(d, 'Array(Tuple(Float64, Float64))'), [
    CAST([(1., 2.)] AS Ring)::Dynamic,
    CAST([(3., 4.)] AS Array(Tuple(Float64, Float64)))::Dynamic]);

DROP TABLE IF EXISTS ring_read;
CREATE TABLE ring_read (d Dynamic) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO ring_read SELECT CAST([(1., 2.)] AS Ring)::Dynamic;
SELECT d.`Array(Tuple(Float64, Float64))`, d.Ring FROM ring_read;
DROP TABLE ring_read;

SET engine_file_truncate_on_insert = 1;
SET output_format_parquet_use_custom_encoder = 1;
SET output_format_parquet_json_as_variant = 1;
SET input_format_parquet_use_native_reader_v3 = 1;

-- Declared complex paths read from shredded objects agree with the `CAST` controls.
INSERT INTO FUNCTION file(currentDatabase() || '_06501_array_tuple.parquet', Parquet)
SELECT '{"a":[{"x":1,"y":"s"},{"x":2}]}'::JSON AS j;
SELECT j, j.a FROM file(currentDatabase() || '_06501_array_tuple.parquet', Parquet, 'j JSON(a Array(Tuple(x Int64)))');
SELECT CAST('{"a":[{"x":1,"y":"s"},{"x":2}]}' AS JSON(a Array(Tuple(x Int64))));

INSERT INTO FUNCTION file(currentDatabase() || '_06501_nested_array.parquet', Parquet)
SELECT '{"a":[[],[1]]}'::JSON(max_dynamic_paths=0, a Array(Array(Int64))) AS j;
SELECT j FROM file(currentDatabase() || '_06501_nested_array.parquet', Parquet, 'j JSON(max_dynamic_paths=0, a Array(Array(Int64)))');

-- A deeply dotted declared path is not shredded, and the depth of the value is limited.
INSERT INTO FUNCTION file(currentDatabase() || '_06501_deep_path.parquet', Parquet)
SELECT CAST('{}', concat('JSON(max_dynamic_paths=0, `', repeat('a.', 29999), 'a` Int64)')) AS j; -- { serverError TOO_DEEP_RECURSION }
