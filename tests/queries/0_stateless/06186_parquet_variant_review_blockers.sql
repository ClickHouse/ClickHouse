-- Tags: no-fasttest
-- no-fasttest: `Parquet` format is not supported in fasttest.

SET engine_file_truncate_on_insert = 1;
SET output_format_parquet_use_custom_encoder = 1;
SET input_format_parquet_use_native_reader_v3 = 1;
SET enable_json_type = 1;
SET output_format_parquet_json_as_variant = 1;

SELECT '-- Variant members of a temporal or decimal type are read back into their own arm';
INSERT INTO FUNCTION file(currentDatabase() || '_06186_date.parquet', Parquet, 'v Variant(Date, String)')
SELECT toDate('2024-01-02');
SELECT v, variantType(v) FROM file(currentDatabase() || '_06186_date.parquet', Parquet, 'v Variant(Date, String)');
INSERT INTO FUNCTION file(currentDatabase() || '_06186_variant.parquet', Parquet, 'v Variant(DateTime(\'UTC\'), Decimal(9, 2), String)')
SELECT toDateTime('2024-01-02 03:04:05', 'UTC') UNION ALL SELECT toDecimal32(1.25, 2) UNION ALL SELECT 'x';
SELECT v, variantType(v) FROM file(currentDatabase() || '_06186_variant.parquet', Parquet, 'v Variant(DateTime(\'UTC\'), Decimal(9, 2), String)') ORDER BY variantType(v);

SELECT '-- A declared path with an empty key';
INSERT INTO FUNCTION file(currentDatabase() || '_06186_empty_key.parquet', Parquet)
SELECT '{"a":{"":1}}'::JSON(max_dynamic_paths = 0) AS j;
SELECT j.`a.` FROM file(currentDatabase() || '_06186_empty_key.parquet', Parquet, 'j JSON(`a.` Int64)');

SELECT '-- A named tuple of unnamed tuples in the residual value';
INSERT INTO FUNCTION file(currentDatabase() || '_06186_named_tuple.parquet', Parquet)
SELECT CAST('{"a":1,"t":{"x":[2]}}', 'JSON(max_dynamic_paths=0, a Int64, t Tuple(x Tuple(UInt64)))') AS j;
SELECT toJSONString(j) FROM file(currentDatabase() || '_06186_named_tuple.parquet', Parquet, 'j JSON');
SELECT j.a, j.t FROM file(currentDatabase() || '_06186_named_tuple.parquet', Parquet, 'j JSON(a Int64, t Tuple(x Tuple(UInt64)))');

SELECT '-- A time outside of the time of day is not a VARIANT time';
INSERT INTO FUNCTION file(currentDatabase() || '_06186_time.parquet', Parquet)
SELECT CAST(v AS Dynamic) AS v FROM format(RowBinary, 'v Time64(6)', unhex('FFFFFFFFFFFFFFFF')); -- { serverError BAD_ARGUMENTS }
INSERT INTO FUNCTION file(currentDatabase() || '_06186_time.parquet', Parquet)
SELECT CAST(toTime64('25:00:00', 6) AS Dynamic) AS v; -- { serverError BAD_ARGUMENTS }

SELECT '-- Scalars without a valid shredded representation stay in the residual value';
INSERT INTO FUNCTION file(currentDatabase() || '_06186_fixed.parquet', Parquet)
SELECT CAST(toFixedString('x', 1) AS Dynamic) AS d;
SELECT d, dynamicType(d) FROM file(currentDatabase() || '_06186_fixed.parquet', Parquet);
SELECT c.path, c.physical_type FROM file(currentDatabase() || '_06186_fixed.parquet', ParquetMetadata) ARRAY JOIN columns AS c ORDER BY c.path;

INSERT INTO FUNCTION file(currentDatabase() || '_06186_timestamp.parquet', Parquet)
SELECT CAST(arrayJoin([toDateTime('2024-01-01 00:00:00', 'UTC'), toDateTime('2024-01-02 00:00:00', 'UTC')]) AS Dynamic) AS d;
SELECT d, dynamicType(d) FROM file(currentDatabase() || '_06186_timestamp.parquet', Parquet) ORDER BY toString(d);
SELECT c.path, c.physical_type FROM file(currentDatabase() || '_06186_timestamp.parquet', ParquetMetadata) ARRAY JOIN columns AS c ORDER BY c.path;

INSERT INTO FUNCTION file(currentDatabase() || '_06186_declared.parquet', Parquet)
SELECT CAST('{"a":"2024-01-01 00:00:00","b":"x","c":1}', 'JSON(max_dynamic_paths=0, a DateTime(\'UTC\'), b FixedString(1), c Int64)') AS j;
SELECT toJSONString(j) FROM file(currentDatabase() || '_06186_declared.parquet', Parquet, 'j JSON');
SELECT c.path, c.physical_type FROM file(currentDatabase() || '_06186_declared.parquet', ParquetMetadata) ARRAY JOIN columns AS c ORDER BY c.path;
