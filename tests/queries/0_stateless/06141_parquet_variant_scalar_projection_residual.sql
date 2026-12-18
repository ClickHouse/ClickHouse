-- Tags: no-fasttest
-- no-fasttest: `Parquet` format is not supported in fasttest.

-- A projection of a shredded `VARIANT` field with a scalar type must also read the rows that are
-- stored in the residual `value` of the field, not only those in its `typed_value`.

SET enable_json_type = 1;
SET engine_file_truncate_on_insert = 1;
SET output_format_parquet_use_custom_encoder = 1;
SET output_format_parquet_json_as_variant = 1;
SET input_format_parquet_use_native_reader_v3 = 1;

-- `a` is shredded as an integer, the string row stays in the residual of the field.
INSERT INTO FUNCTION file(currentDatabase() || '_schemaconverter_1.parquet', Parquet)
SELECT j FROM
(
    SELECT 1 AS n, CAST('{"a":1}' AS JSON) AS j
    UNION ALL SELECT 2, CAST('{"a":2}' AS JSON)
    UNION ALL SELECT 3, CAST('{"a":"3"}' AS JSON)
)
ORDER BY n;

SELECT 'projection', j.a
FROM file(currentDatabase() || '_schemaconverter_1.parquet', Parquet, 'j JSON(a UInt64)')
ORDER BY j.a
FORMAT TSVRaw;

SELECT 'nullable projection', j.a
FROM file(currentDatabase() || '_schemaconverter_1.parquet', Parquet, 'j JSON(a Nullable(UInt64))')
ORDER BY j.a
FORMAT TSVRaw;

SELECT 'whole object', toString(j)
FROM file(currentDatabase() || '_schemaconverter_1.parquet', Parquet, 'j JSON(a UInt64)')
ORDER BY toString(j)
FORMAT TSVRaw;
