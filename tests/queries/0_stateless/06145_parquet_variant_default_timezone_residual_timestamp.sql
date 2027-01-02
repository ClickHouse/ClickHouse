-- Tags: no-fasttest
-- no-fasttest: `Parquet` format is not supported in fasttest.

-- A `DateTime`/`DateTime64` with the default time zone holds an instant, like one with an explicit time zone,
-- so the residual `VARIANT` value writes it as a UTC-adjusted timestamp, as the shredded `typed_value` does.

SET engine_file_truncate_on_insert = 1;
SET output_format_parquet_use_custom_encoder = 1;
SET input_format_parquet_use_native_reader_v3 = 1;
SET allow_experimental_dynamic_type = 1;
SET session_timezone = 'Europe/Berlin';

SELECT '-- Residual';
INSERT INTO FUNCTION file(currentDatabase() || '_writer_3_residual.parquet', Parquet)
SELECT arrayJoin([
    CAST(toDateTime64('2024-01-01 12:00:00', 6) AS Dynamic),
    CAST(toDateTime64('2024-01-01 12:00:00.123456789', 9) AS Dynamic),
    CAST(toDateTime('2024-01-01 12:00:00') AS Dynamic),
    CAST('a' AS Dynamic), CAST('b' AS Dynamic), CAST('c' AS Dynamic), CAST('d' AS Dynamic)]) AS d;

SELECT dynamicType(d), toString(CAST(d, 'DateTime64(9, \'UTC\')'))
FROM file(currentDatabase() || '_writer_3_residual.parquet', Parquet, 'd Dynamic')
WHERE dynamicType(d) != 'String'
ORDER BY 1, 2;

SELECT '-- Shredded';
INSERT INTO FUNCTION file(currentDatabase() || '_writer_3_shredded.parquet', Parquet)
SELECT CAST(toDateTime64('2024-01-01 12:00:00', 6) AS Dynamic) AS d;

SELECT toString(CAST(d, 'DateTime64(9, \'UTC\')'))
FROM file(currentDatabase() || '_writer_3_shredded.parquet', Parquet, 'd Dynamic');
