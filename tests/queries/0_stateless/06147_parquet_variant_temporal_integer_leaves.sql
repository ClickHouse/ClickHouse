-- Tags: no-fasttest
-- no-fasttest: `Parquet` format is not supported in fasttest.

-- Dates, date-times and integers all have integral carriers, but a value is written into a temporal or an
-- integral shredded `typed_value` leaf only when its type has the same meaning; otherwise it stays in the
-- residual `value`.

SET engine_file_truncate_on_insert = 1;
SET output_format_parquet_use_custom_encoder = 1;
SET input_format_parquet_use_native_reader_v3 = 1;
SET allow_experimental_dynamic_type = 1;

SELECT '-- An integer next to a Date leaf';
INSERT INTO FUNCTION file(currentDatabase() || '_writer_5_date_leaf.parquet', Parquet)
SELECT arrayJoin([CAST(toDate('1970-01-02') AS Dynamic), CAST(toDate('1970-01-03') AS Dynamic), CAST(toUInt64(42) AS Dynamic)]) AS d;
SELECT toString(d), dynamicType(d) LIKE 'Date%' FROM file(currentDatabase() || '_writer_5_date_leaf.parquet', Parquet, 'd Dynamic') ORDER BY 1;

SELECT '-- A date next to an integer leaf';
INSERT INTO FUNCTION file(currentDatabase() || '_writer_5_int_leaf.parquet', Parquet)
SELECT arrayJoin([CAST(toInt64(1) AS Dynamic), CAST(toInt64(2) AS Dynamic), CAST(toDate('2024-01-01') AS Dynamic)]) AS d;
SELECT toString(d), dynamicType(d) FROM file(currentDatabase() || '_writer_5_int_leaf.parquet', Parquet, 'd Dynamic') ORDER BY 1;

SELECT '-- A DateTime next to an integer leaf';
INSERT INTO FUNCTION file(currentDatabase() || '_writer_5_datetime.parquet', Parquet)
SELECT arrayJoin([CAST(toUInt32(1) AS Dynamic), CAST(toUInt32(2) AS Dynamic), CAST(toDateTime('2024-01-01 00:00:00', 'UTC') AS Dynamic)]) AS d;
SELECT toString(d), dynamicType(d) FROM file(currentDatabase() || '_writer_5_datetime.parquet', Parquet, 'd Dynamic') ORDER BY 1;

SELECT '-- An integer next to a nested Date leaf';
INSERT INTO FUNCTION file(currentDatabase() || '_writer_5_nested.parquet', Parquet)
SELECT arrayJoin([
    CAST(CAST(tuple(toDate('1970-01-02')), 'Tuple(x Date)') AS Dynamic),
    CAST(CAST(tuple(toDate('1970-01-03')), 'Tuple(x Date)') AS Dynamic),
    CAST(CAST(tuple(42::UInt16), 'Tuple(x UInt16)') AS Dynamic)]) AS d;
SELECT toString(d) FROM file(currentDatabase() || '_writer_5_nested.parquet', Parquet, 'd Dynamic') ORDER BY 1;
