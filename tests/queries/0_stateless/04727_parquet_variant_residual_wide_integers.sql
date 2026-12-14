-- Tags: no-fasttest
-- no-fasttest: `Parquet` format is not supported in fasttest.

-- Ambiguous scalar `Dynamic` values go to the residual `value` encoding (`constructShreddedType`
-- returns no shredded type on ties). The widest `VARIANT` integer is `INT64`, so an integer out of
-- its range is rejected instead of being written as a value of another type (e.g. `DECIMAL16`),
-- which would be read back as that type. Integers in the `Int64` range keep the `INT64` primitive.

SET engine_file_truncate_on_insert = 1;
SET output_format_parquet_use_custom_encoder = 1;
SET output_format_parquet_json_as_variant = 1;
SET enable_json_type = 1;
SET allow_experimental_dynamic_type = 1;
SET input_format_parquet_use_native_reader_v3 = 1;

SELECT '-- UInt64 above Int64 range mixed with a string (ambiguous, residual encoding)';
INSERT INTO FUNCTION file(currentDatabase() || '04727_variant_residual_uint64.parquet', Parquet)
SELECT arrayJoin([CAST(18446744073709551615::UInt64 AS Dynamic), CAST('x' AS Dynamic)]) AS d; -- { serverError BAD_ARGUMENTS }

SELECT '-- UInt64 within Int64 range keeps the INT64 primitive';
INSERT INTO FUNCTION file(currentDatabase() || '04727_variant_residual_uint64_small.parquet', Parquet)
SELECT arrayJoin([CAST(42::UInt64 AS Dynamic), CAST('x' AS Dynamic)]) AS d;
SELECT d, dynamicType(d) FROM file(currentDatabase() || '04727_variant_residual_uint64_small.parquet', Parquet, 'd Dynamic') ORDER BY toString(d);

SELECT '-- Residual Int128 / UInt128 / Int256 / UInt256 out of the Int64 range are rejected';
INSERT INTO FUNCTION file(currentDatabase() || '04727_variant_residual_wide.parquet', Parquet)
SELECT arrayJoin([CAST(99999999999999999999999999999999999999::Int128 AS Dynamic), CAST('a' AS Dynamic)]) AS d; -- { serverError BAD_ARGUMENTS }
INSERT INTO FUNCTION file(currentDatabase() || '04727_variant_residual_wide.parquet', Parquet)
SELECT arrayJoin([CAST(18446744073709551616::UInt128 AS Dynamic), CAST('a' AS Dynamic)]) AS d; -- { serverError BAD_ARGUMENTS }
INSERT INTO FUNCTION file(currentDatabase() || '04727_variant_residual_wide.parquet', Parquet)
SELECT arrayJoin([CAST(-18446744073709551617::Int256 AS Dynamic), CAST('a' AS Dynamic)]) AS d; -- { serverError BAD_ARGUMENTS }
INSERT INTO FUNCTION file(currentDatabase() || '04727_variant_residual_wide.parquet', Parquet)
SELECT arrayJoin([CAST(18446744073709551618::UInt256 AS Dynamic), CAST('a' AS Dynamic)]) AS d; -- { serverError BAD_ARGUMENTS }

SELECT '-- Residual wide integers that fit Int64 keep the INT64 primitive';
INSERT INTO FUNCTION file(currentDatabase() || '04727_variant_residual_wide_small.parquet', Parquet)
SELECT arrayJoin([
    CAST(-100::Int128 AS Dynamic),
    CAST(100::UInt256 AS Dynamic),
    CAST('a' AS Dynamic),
    CAST('b' AS Dynamic)]) AS d;
SELECT d, dynamicType(d) FROM file(currentDatabase() || '04727_variant_residual_wide_small.parquet', Parquet, 'd Dynamic') ORDER BY toString(d);
